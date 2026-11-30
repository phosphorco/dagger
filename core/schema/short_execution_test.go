package schema

import (
	"testing"

	"github.com/dagger/dagger/core"
	"github.com/dagger/dagger/dagql"
	"github.com/dagger/dagger/dagql/call"
	"github.com/dagger/dagger/engine/engineutil"
	"github.com/stretchr/testify/require"
)

func TestShortExecutionAllowanceArgumentConversion(t *testing.T) {
	for _, value := range []int{1, engineutil.MaxShortExecutionTimeoutMs} {
		args := containerExecArgs{ContainerExecOpts: core.ContainerExecOpts{
			DisableDaggerInDagger:   true,
			ShortExecutionTimeoutMs: &value,
		}}
		for _, currentView := range []bool{false, true} {
			nested, err := execNesting(currentView, args)
			require.NoError(t, err)
			require.False(t, nested)
		}
	}
	for _, value := range []int{0, -1, engineutil.MaxShortExecutionTimeoutMs + 1} {
		_, err := execNesting(true, containerExecArgs{ContainerExecOpts: core.ContainerExecOpts{
			DisableDaggerInDagger:   true,
			ShortExecutionTimeoutMs: &value,
		}})
		require.ErrorContains(t, err, "shortExecutionTimeoutMs")
	}
	value := 1
	_, err := execNesting(true, containerExecArgs{ContainerExecOpts: core.ContainerExecOpts{ShortExecutionTimeoutMs: &value}})
	require.ErrorContains(t, err, "without Dagger API access")
	_, err = execNesting(false, containerExecArgs{ContainerExecOpts: core.ContainerExecOpts{
		ExperimentalPrivilegedNesting: true,
		ShortExecutionTimeoutMs:       &value,
	}})
	require.ErrorContains(t, err, "without Dagger API access")
	nested, err := execNesting(true, containerExecArgs{})
	require.NoError(t, err)
	require.True(t, nested, "an omitted allowance changed current default nesting")
}

func TestShortExecutionPublicArgumentReachesLazyExecution(t *testing.T) {
	for _, view := range []call.View{"v0.21.0", "v1.0.0-beta.23"} {
		t.Run(string(view), func(t *testing.T) {
			ctx, dag := newNestingTestServer(t, view)
			var ordinaryRecipe string
			for _, declared := range []bool{false, true} {
				args := []dagql.NamedInput{{Name: "args", Value: dagql.ArrayInput[dagql.String]{"true"}}}
				if view != "v0.21.0" {
					args = append(args, dagql.NamedInput{Name: "disableDaggerInDagger", Value: dagql.Boolean(true)})
				}
				if declared {
					args = append(args, dagql.NamedInput{Name: "shortExecutionTimeoutMs", Value: dagql.Opt(dagql.Int(50))})
				}
				var container dagql.ObjectResult[*core.Container]
				require.NoError(t, dag.Select(ctx, dag.Root(), &container,
					dagql.Selector{Field: "container"},
					dagql.Selector{Field: "withExec", View: view, Args: args},
				))
				lazy, ok := container.Self().Lazy.(*core.ContainerExecLazy)
				require.True(t, ok)
				if declared {
					require.NotNil(t, lazy.State.Opts.ShortExecutionTimeoutMs)
					require.Equal(t, 50, *lazy.State.Opts.ShortExecutionTimeoutMs)
				} else {
					require.Nil(t, lazy.State.Opts.ShortExecutionTimeoutMs)
				}
				require.False(t, lazy.State.Opts.ExperimentalPrivilegedNesting)
				recipe, err := container.RecipeID(ctx)
				require.NoError(t, err)
				var names []string
				for _, arg := range recipe.Args() {
					names = append(names, arg.Name())
				}
				if declared {
					require.Contains(t, names, "shortExecutionTimeoutMs")
					require.NotEqual(t, ordinaryRecipe, recipe.Digest().String())
				} else {
					require.NotContains(t, names, "shortExecutionTimeoutMs")
					ordinaryRecipe = recipe.Digest().String()
					t.Logf("omitted allowance recipe view=%s digest=%s", view, ordinaryRecipe)
				}
			}
			for _, value := range []int{0, -1, engineutil.MaxShortExecutionTimeoutMs + 1} {
				var rejected dagql.ObjectResult[*core.Container]
				args := []dagql.NamedInput{
					{Name: "args", Value: dagql.ArrayInput[dagql.String]{"true"}},
					{Name: "shortExecutionTimeoutMs", Value: dagql.Opt(dagql.Int(value))},
				}
				if view != "v0.21.0" {
					args = append(args, dagql.NamedInput{Name: "disableDaggerInDagger", Value: dagql.Boolean(true)})
				}
				err := dag.Select(ctx, dag.Root(), &rejected,
					dagql.Selector{Field: "container"},
					dagql.Selector{Field: "withExec", View: view, Args: args},
				)
				require.ErrorContains(t, err, "shortExecutionTimeoutMs")
			}
		})
	}
}
