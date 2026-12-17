package graphql

import (
	"context"
	"testing"

	"github.com/99designs/gqlgen/graphql"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/vektah/gqlparser/v2/ast"
)

func simulateField(alias string) *ast.Field {
	return &ast.Field{Name: simulateStateChangesField, Alias: alias}
}

func TestSimulationLimitMutateOperationContext(t *testing.T) {
	newOpCtx := func(operation ast.Operation, set ast.SelectionSet, fragments ast.FragmentDefinitionList) *graphql.OperationContext {
		return &graphql.OperationContext{
			Doc: &ast.QueryDocument{
				Operations: ast.OperationList{{Operation: operation, SelectionSet: set}},
				Fragments:  fragments,
			},
		}
	}

	t.Run("one simulation passes", func(t *testing.T) {
		opCtx := newOpCtx(ast.Query, ast.SelectionSet{simulateField(simulateStateChangesField), field("blendPools", nil)}, nil)
		assert.Nil(t, SimulationLimit{}.MutateOperationContext(context.Background(), opCtx))
	})

	t.Run("two aliases are rejected", func(t *testing.T) {
		opCtx := newOpCtx(ast.Query, ast.SelectionSet{simulateField("a"), simulateField("b")}, nil)

		err := SimulationLimit{}.MutateOperationContext(context.Background(), opCtx)
		require.NotNil(t, err)
		assert.Equal(t, errTooManySimulations, err.Extensions["code"])
		assert.Contains(t, err.Message, "exceeds the limit of 1")
	})

	t.Run("fields sharing a response key count once", func(t *testing.T) {
		set := ast.SelectionSet{
			simulateField(simulateStateChangesField),
			&ast.InlineFragment{SelectionSet: ast.SelectionSet{simulateField(simulateStateChangesField)}},
		}
		assert.Nil(t, SimulationLimit{}.MutateOperationContext(context.Background(), newOpCtx(ast.Query, set, nil)))
	})

	t.Run("aliases in inline fragments and fragment spreads are counted", func(t *testing.T) {
		fragments := ast.FragmentDefinitionList{{Name: "Extra", SelectionSet: ast.SelectionSet{simulateField("c")}}}
		set := ast.SelectionSet{
			simulateField("a"),
			&ast.InlineFragment{SelectionSet: ast.SelectionSet{simulateField("b")}},
			&ast.FragmentSpread{Name: "Extra"},
		}

		err := SimulationLimit{Max: 2}.MutateOperationContext(context.Background(), newOpCtx(ast.Query, set, fragments))
		require.NotNil(t, err)
		assert.Contains(t, err.Message, "3 times")
	})

	t.Run("a fragment that spreads itself does not loop", func(t *testing.T) {
		fragments := ast.FragmentDefinitionList{{
			Name:         "Loop",
			SelectionSet: ast.SelectionSet{simulateField("a"), &ast.FragmentSpread{Name: "Loop"}},
		}}
		set := ast.SelectionSet{&ast.FragmentSpread{Name: "Loop"}}
		assert.Nil(t, SimulationLimit{}.MutateOperationContext(context.Background(), newOpCtx(ast.Query, set, fragments)))
	})

	t.Run("a simulation nested below the root is not counted", func(t *testing.T) {
		set := ast.SelectionSet{field("accountByAddress", ast.SelectionSet{simulateField("a"), simulateField("b")})}
		assert.Nil(t, SimulationLimit{}.MutateOperationContext(context.Background(), newOpCtx(ast.Query, set, nil)))
	})

	t.Run("a non-query operation is not checked", func(t *testing.T) {
		opCtx := newOpCtx(ast.Mutation, ast.SelectionSet{simulateField("a"), simulateField("b")}, nil)
		assert.Nil(t, SimulationLimit{}.MutateOperationContext(context.Background(), opCtx))
	})

	t.Run("an unknown operation name is not checked", func(t *testing.T) {
		opCtx := newOpCtx(ast.Query, ast.SelectionSet{simulateField("a"), simulateField("b")}, nil)
		opCtx.OperationName = "Missing"
		assert.Nil(t, SimulationLimit{}.MutateOperationContext(context.Background(), opCtx))
	})
}
