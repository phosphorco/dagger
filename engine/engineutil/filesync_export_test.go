package engineutil_test

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"runtime/pprof"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/dagger/dagger/engine"
	"github.com/dagger/dagger/engine/client"
	"github.com/dagger/dagger/engine/engineutil"
	"github.com/dagger/dagger/internal/buildkit/session/filesync"
	"github.com/dagger/dagger/internal/fsutil"
	"github.com/dagger/dagger/internal/fsutil/types"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/test/bufconn"
)

type directoryExportCaller struct{ conn *grpc.ClientConn }

func (c directoryExportCaller) Conn() *grpc.ClientConn { return c.conn }
func (directoryExportCaller) Supports(method string) bool {
	return method == "/moby.filesync.v1.FileSend/DiffCopy"
}

func directoryExportClient(t *testing.T, target filesync.FileSendServer, options ...grpc.DialOption) (*engineutil.Client, *grpc.Server) {
	t.Helper()
	listener := bufconn.Listen(64 << 10)
	server := grpc.NewServer(grpc.InitialWindowSize(64<<10), grpc.InitialConnWindowSize(64<<10))
	filesync.RegisterFileSendServer(server, target)
	served := make(chan error, 1)
	go func() { served <- server.Serve(listener) }()
	t.Cleanup(func() {
		server.Stop()
		_ = listener.Close()
		select {
		case err := <-served:
			if err != nil && !errors.Is(err, grpc.ErrServerStopped) {
				t.Errorf("in-memory attachable server: %v", err)
			}
		case <-time.After(5 * time.Second):
			t.Error("in-memory attachable server did not stop")
		}
	})
	options = append(options,
		grpc.WithTransportCredentials(insecure.NewCredentials()),
		grpc.WithContextDialer(func(ctx context.Context, _ string) (net.Conn, error) {
			return listener.DialContext(ctx)
		}),
		grpc.WithInitialWindowSize(64<<10), grpc.WithInitialConnWindowSize(64<<10))
	conn, err := grpc.NewClient("passthrough:///directory-export-fixture", options...)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := conn.Close(); err != nil {
			t.Error(err)
		}
	})
	c, err := engineutil.NewClient(t.Context(), &engineutil.Opts{
		GetClientCaller: func(context.Context, string) (engineutil.SessionCaller, error) {
			return directoryExportCaller{conn}, nil
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	return c, server
}

func directoryExportContext(ctx context.Context) context.Context {
	return engine.ContextWithClientMetadata(ctx, &engine.ClientMetadata{ClientID: "directory-export-fixture"})
}

func TestLocalDirExportPreservesDirectory(t *testing.T) {
	source, destination := t.TempDir(), filepath.Join(t.TempDir(), "exported")
	if err := os.Mkdir(filepath.Join(source, "empty"), 0o755); err != nil {
		t.Fatal(err)
	}
	contents := bytes.Repeat([]byte("directory export\n"), 8192)
	if err := os.WriteFile(filepath.Join(source, "payload"), contents, 0o640); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(source, "zero"), nil, 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink("payload", filepath.Join(source, "link")); err != nil {
		t.Fatal(err)
	}
	filesyncer, err := client.NewFilesyncer()
	if err != nil {
		t.Fatal(err)
	}
	c, _ := directoryExportClient(t, filesyncer.AsTarget())
	ctx, cancel := context.WithTimeout(directoryExportContext(t.Context()), 10*time.Second)
	defer cancel()
	if err := c.LocalDirExport(ctx, source, destination, false, nil); err != nil {
		t.Fatal(err)
	}
	got, err := os.ReadFile(filepath.Join(destination, "payload"))
	if err != nil || !bytes.Equal(got, contents) {
		t.Fatalf("exported bytes differ: %v", err)
	}
	info, err := os.Stat(filepath.Join(destination, "payload"))
	if err != nil || info.Mode().Perm() != 0o640 {
		t.Fatalf("exported mode differs: %v, %v", info, err)
	}
	entries, err := os.ReadDir(filepath.Join(destination, "empty"))
	if err != nil || len(entries) != 0 {
		t.Fatalf("empty directory differs: %v, %v", entries, err)
	}
	zero, err := os.Stat(filepath.Join(destination, "zero"))
	if err != nil || zero.Size() != 0 {
		t.Fatalf("empty file differs: %v, %v", zero, err)
	}
	link, err := os.Readlink(filepath.Join(destination, "link"))
	if err != nil || link != "payload" {
		t.Fatalf("symlink differs: %q, %v", link, err)
	}
}

func TestLocalFSExportJoinsAfterReceiverLoss(t *testing.T) {
	executable, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()
	cmd := exec.CommandContext(ctx, executable, "-test.run=^TestLocalFSExportLostReceiverHelper$", "-test.v")
	cmd.Env = append(os.Environ(), "DAGGER_EXPORT_LOST_RECEIVER_HELPER=1")
	cmd.WaitDelay = 2 * time.Second
	output, err := cmd.CombinedOutput()
	t.Logf("owned receiver-loss helper output:\n%s", output)
	if ctx.Err() != nil {
		t.Fatalf("fixture unavailable: owned helper exceeded its bound: %v", ctx.Err())
	}
	if err != nil {
		if strings.Contains(string(output), "EXPORT_JOIN_AFTER_PEER_LOSS_FAILED") {
			t.Fatalf("directory export did not join after its client transport ended: %v", err)
		}
		t.Fatalf("receiver-loss fixture unavailable before its liveness assertion: %v", err)
	}
}

type stalledDirectoryReceiver struct {
	filesync.UnimplementedFileSendServer
	ended chan error
}

func (r *stalledDirectoryReceiver) DiffCopy(stream filesync.FileSend_DiffCopyServer) (err error) {
	defer func() { r.ended <- err }()
	var ids []uint32
	for id := uint32(0); ; id++ {
		var packet types.Packet
		if err := stream.RecvMsg(&packet); err != nil {
			return err
		}
		if packet.Type != types.PACKET_STAT {
			return fmt.Errorf("expected directory stat, got %v", packet.Type)
		}
		if packet.Stat == nil {
			break
		}
		if os.FileMode(packet.Stat.Mode).IsRegular() {
			ids = append(ids, id)
		}
	}
	if len(ids) != 160 {
		return fmt.Errorf("fixture expected 160 regular files, got %d", len(ids))
	}
	for _, id := range ids {
		if err := stream.SendMsg(&types.Packet{Type: types.PACKET_REQ, ID: id}); err != nil {
			return err
		}
	}
	<-stream.Context().Done()
	return stream.Context().Err()
}

type directoryRequestBarrier struct {
	grpc.ClientStream
	received int
	full     chan struct{}
	release  <-chan struct{}
}

func (s *directoryRequestBarrier) RecvMsg(message any) error {
	if err := s.ClientStream.RecvMsg(message); err != nil {
		return err
	}
	if packet, ok := message.(*types.Packet); ok && packet.Type == types.PACKET_REQ {
		s.received++
		if s.received == 133 {
			close(s.full)
			<-s.release
		}
	}
	return nil
}

type observedExportFS struct {
	fsutil.FS
	opened chan struct{}
	closed chan struct{}
	count  atomic.Int32
}

func (f *observedExportFS) Open(path string) (io.ReadCloser, error) {
	r, err := f.FS.Open(path)
	if err != nil {
		return nil, err
	}
	f.count.Add(1)
	f.opened <- struct{}{}
	return &observedExportFile{ReadCloser: r, closed: f.closed}, nil
}

type observedExportFile struct {
	io.ReadCloser
	closed chan<- struct{}
}

func (f *observedExportFile) Close() error {
	err := f.ReadCloser.Close()
	f.closed <- struct{}{}
	return err
}

func TestLocalFSExportLostReceiverHelper(t *testing.T) {
	if os.Getenv("DAGGER_EXPORT_LOST_RECEIVER_HELPER") != "1" {
		return
	}
	ctx, cancel := context.WithTimeout(directoryExportContext(t.Context()), 20*time.Second)
	defer cancel()
	await := func(done <-chan struct{}, phase string) {
		t.Helper()
		select {
		case <-done:
		case <-ctx.Done():
			var stacks bytes.Buffer
			_ = pprof.Lookup("goroutine").WriteTo(&stacks, 2)
			t.Fatalf("fixture unavailable at %s: %v\n%s", phase, ctx.Err(), stacks.Bytes())
		}
	}
	source := t.TempDir()
	for i := 0; i < 160; i++ {
		file, err := os.Create(filepath.Join(source, fmt.Sprintf("file-%03d", i)))
		if err != nil {
			t.Fatal(err)
		}
		err = file.Truncate(4 << 20)
		closeErr := file.Close()
		if err != nil || closeErr != nil {
			t.Fatalf("sparse fixture: %v, %v", err, closeErr)
		}
	}
	base, err := fsutil.NewFS(source)
	if err != nil {
		t.Fatal(err)
	}
	observed := &observedExportFS{FS: base, opened: make(chan struct{}, 160), closed: make(chan struct{}, 160)}
	full, release := make(chan struct{}), make(chan struct{})
	var releaseOnce sync.Once
	unblock := func() { releaseOnce.Do(func() { close(release) }) }
	t.Cleanup(unblock)
	rpcContext := make(chan context.Context, 1)
	receiver := &stalledDirectoryReceiver{ended: make(chan error, 1)}
	c, server := directoryExportClient(t, receiver, grpc.WithStreamInterceptor(
		func(ctx context.Context, desc *grpc.StreamDesc, cc *grpc.ClientConn, method string, streamer grpc.Streamer, opts ...grpc.CallOption) (grpc.ClientStream, error) {
			stream, err := streamer(ctx, desc, cc, method, opts...)
			if err != nil {
				return nil, err
			}
			rpcContext <- stream.Context()
			return &directoryRequestBarrier{ClientStream: stream, full: full, release: release}, nil
		}))
	ended := make(chan error, 1)
	go func() { ended <- c.LocalFSExport(ctx, observed, "unused-fixture-destination", false, nil) }()
	await(full, "133rd received file request")
	for range 4 {
		await(observed.opened, "four active file senders")
	}
	var rpc context.Context
	select {
	case rpc = <-rpcContext:
	case <-ctx.Done():
		t.Fatal("fixture unavailable: missing original RPC context")
	}
	if rpc.Err() != nil || ctx.Err() != nil || observed.count.Load() != 4 {
		t.Fatalf("fixture unavailable before receiver loss: RPC=%v operation=%v opened=%d", rpc.Err(), ctx.Err(), observed.count.Load())
	}
	select {
	case <-observed.closed:
		t.Fatal("fixture unavailable: a file sender completed before receiver loss")
	default:
	}
	server.Stop()
	select {
	case err := <-receiver.ended:
		if err == nil {
			t.Fatal("fixture unavailable: receiver ended without transport loss")
		}
		t.Logf("receiver ended: %v", err)
	case <-ctx.Done():
		t.Fatal("fixture unavailable: receiver handler did not end")
	}
	for range 4 {
		await(observed.closed, "all active source handles closed")
	}
	unblock()
	select {
	case err := <-ended:
		if err == nil {
			t.Fatal("lost receiver was reported as a successful export")
		}
		if observed.count.Load() != 4 {
			t.Fatalf("fixture did not retain backpressure: opened %d files", observed.count.Load())
		}
		var exportError *engineutil.LocalExportError
		if !errors.As(err, &exportError) {
			t.Fatalf("lost receiver was not reported as an infrastructure export failure: %T %v", err, err)
		}
		if rpc.Err() == nil {
			t.Fatal("export returned while its original file-send call remained open")
		}
		t.Logf("export joined with native error: %v; original RPC: %v; opened/closed=4/4", err, rpc.Err())
	case <-time.After(2 * time.Second):
		var stacks bytes.Buffer
		if err := pprof.Lookup("goroutine").WriteTo(&stacks, 2); err != nil {
			t.Fatal(err)
		}
		t.Logf("owned helper goroutines after peer loss:\n%s", stacks.Bytes())
		if !strings.Contains(stacks.String(), "fsutil.(*sender).queue") || !strings.Contains(stacks.String(), "errgroup.(*Group).Wait") {
			t.Fatal("fixture unavailable: expected sender queue/join stack was not observed")
		}
		t.Fatalf("EXPORT_JOIN_AFTER_PEER_LOSS_FAILED: receiver ended and source handles closed, directory sender join remains blocked; original RPC: %v", rpc.Err())
	}
}

type silentDirectoryReceiver struct {
	filesync.UnimplementedFileSendServer
	ended chan error
}

func (r *silentDirectoryReceiver) DiffCopy(stream filesync.FileSend_DiffCopyServer) (err error) {
	defer func() { r.ended <- err }()
	requested := false
	for id := uint32(0); ; id++ {
		var packet types.Packet
		if err := stream.RecvMsg(&packet); err != nil {
			return err
		}
		if packet.Stat == nil {
			break
		}
		if !requested && os.FileMode(packet.Stat.Mode).IsRegular() {
			if err := stream.SendMsg(&types.Packet{Type: types.PACKET_REQ, ID: id}); err != nil {
				return err
			}
			requested = true
		}
	}
	<-stream.Context().Done()
	return stream.Context().Err()
}

func TestLocalFSExportCancelsLiveTransferWithoutProgress(t *testing.T) {
	engineutil.SetExportStallTimeout(t, 500*time.Millisecond)
	source := t.TempDir()
	for i := 0; i < 4; i++ {
		file, err := os.Create(filepath.Join(source, fmt.Sprintf("file-%d", i)))
		if err != nil {
			t.Fatal(err)
		}
		err = file.Truncate(4 << 20)
		closeErr := file.Close()
		if err != nil || closeErr != nil {
			t.Fatalf("sparse fixture: %v, %v", err, closeErr)
		}
	}
	fs, err := fsutil.NewFS(source)
	if err != nil {
		t.Fatal(err)
	}
	rpcContext := make(chan context.Context, 1)
	receiver := &silentDirectoryReceiver{ended: make(chan error, 1)}
	c, _ := directoryExportClient(t, receiver, grpc.WithStreamInterceptor(
		func(ctx context.Context, desc *grpc.StreamDesc, cc *grpc.ClientConn, method string, streamer grpc.Streamer, opts ...grpc.CallOption) (grpc.ClientStream, error) {
			stream, err := streamer(ctx, desc, cc, method, opts...)
			if err == nil {
				rpcContext <- stream.Context()
			}
			return stream, err
		}))
	ctx, cancel := context.WithTimeout(directoryExportContext(t.Context()), 20*time.Second)
	defer cancel()
	err = c.LocalFSExport(ctx, fs, "unused-fixture-destination", false, nil)
	if ctx.Err() != nil {
		t.Fatalf("export ended only at the test's own bound, not its no-progress budget: %v", err)
	}
	if !errors.Is(err, engineutil.ErrExportStalled) {
		t.Fatalf("live receiver without progress was not reported as stalled: %v", err)
	}
	var exportError *engineutil.LocalExportError
	if !errors.As(err, &exportError) {
		t.Fatalf("stalled export was not an infrastructure export failure: %T %v", err, err)
	}
	if rpc := <-rpcContext; rpc.Err() == nil {
		t.Fatal("stalled export returned while its original file-send call remained open")
	}
	select {
	case ended := <-receiver.ended:
		t.Logf("export: %v; receiver ended: %v", err, ended)
	case <-ctx.Done():
		t.Fatal("receiver was not released after the stalled export ended")
	}
}

type paceDirectoryReceiver struct {
	filesync.UnimplementedFileSendServer
	pause    time.Duration
	received map[string][]byte
}

func (r *paceDirectoryReceiver) DiffCopy(stream filesync.FileSend_DiffCopyServer) error {
	paths := map[uint32]string{}
	for id := uint32(0); ; id++ {
		var packet types.Packet
		if err := stream.RecvMsg(&packet); err != nil {
			return err
		}
		if packet.Stat == nil {
			break
		}
		if os.FileMode(packet.Stat.Mode).IsRegular() {
			paths[id] = packet.Stat.Path
		}
	}
	for id, path := range paths {
		if err := stream.SendMsg(&types.Packet{Type: types.PACKET_REQ, ID: id}); err != nil {
			return err
		}
		for {
			var packet types.Packet
			if err := stream.RecvMsg(&packet); err != nil {
				return err
			}
			if packet.Type != types.PACKET_DATA || packet.ID != id {
				return fmt.Errorf("expected data for %d, got %v %d", id, packet.Type, packet.ID)
			}
			if len(packet.Data) == 0 {
				break
			}
			r.received[path] = append(r.received[path], packet.Data...)
		}
		time.Sleep(r.pause)
	}
	if err := stream.SendMsg(&types.Packet{Type: types.PACKET_FIN}); err != nil {
		return err
	}
	var packet types.Packet
	if err := stream.RecvMsg(&packet); err != nil || packet.Type != types.PACKET_FIN {
		return fmt.Errorf("expected final acknowledgement, got %v: %w", packet.Type, err)
	}
	return nil
}

func TestLocalFSExportHasNoTotalDurationCap(t *testing.T) {
	engineutil.SetExportStallTimeout(t, time.Second)
	source := t.TempDir()
	want := map[string][]byte{}
	for i := 0; i < 8; i++ {
		name := fmt.Sprintf("file-%d", i)
		want[name] = bytes.Repeat([]byte{byte('a' + i)}, 64<<10)
		if err := os.WriteFile(filepath.Join(source, name), want[name], 0o644); err != nil {
			t.Fatal(err)
		}
	}
	fs, err := fsutil.NewFS(source)
	if err != nil {
		t.Fatal(err)
	}
	receiver := &paceDirectoryReceiver{pause: 300 * time.Millisecond, received: map[string][]byte{}}
	c, _ := directoryExportClient(t, receiver)
	ctx, cancel := context.WithTimeout(directoryExportContext(t.Context()), 20*time.Second)
	defer cancel()
	started := time.Now()
	if err := c.LocalFSExport(ctx, fs, "unused-fixture-destination", false, nil); err != nil {
		t.Fatalf("slow but progressing export failed after %s: %v", time.Since(started), err)
	}
	if elapsed := time.Since(started); elapsed < 2*time.Second {
		t.Fatalf("fixture did not outlast the no-progress budget: %s", elapsed)
	}
	for name, contents := range want {
		if !bytes.Equal(receiver.received[name], contents) {
			t.Fatalf("%s: received %d bytes, want %d", name, len(receiver.received[name]), len(contents))
		}
	}
}
