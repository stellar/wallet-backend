package graphql

import (
	"context"

	"github.com/99designs/gqlgen/graphql"
	"github.com/vektah/gqlparser/v2/ast"
	"github.com/vektah/gqlparser/v2/gqlerror"
)

// MaxSimulationsPerOperation is how many simulateStateChanges fields one
// operation may select. Each one runs a full simulation, which the complexity
// limit does not price.
const MaxSimulationsPerOperation = 1

// simulateStateChangesField is the name of the query field the limit counts.
const simulateStateChangesField = "simulateStateChanges"

// errTooManySimulations is the extensions "code" returned when an operation
// selects more than MaxSimulationsPerOperation simulations.
const errTooManySimulations = "TOO_MANY_SIMULATIONS"

// SimulationLimit is a gqlgen HandlerExtension + OperationContextMutator that
// rejects operations selecting simulateStateChanges more than Max times,
// counting aliases and fields reached through fragments.
type SimulationLimit struct {
	Max int
}

var _ interface {
	graphql.HandlerExtension
	graphql.OperationContextMutator
} = SimulationLimit{}

func (SimulationLimit) ExtensionName() string { return "SimulationLimit" }

func (SimulationLimit) Validate(_ graphql.ExecutableSchema) error { return nil }

// MutateOperationContext rejects the operation with a TOO_MANY_SIMULATIONS
// error before any resolver runs.
func (l SimulationLimit) MutateOperationContext(_ context.Context, opCtx *graphql.OperationContext) *gqlerror.Error {
	limit := l.Max
	if limit <= 0 {
		limit = MaxSimulationsPerOperation
	}

	op := opCtx.Doc.Operations.ForName(opCtx.OperationName)
	if op == nil || op.Operation != ast.Query {
		return nil
	}

	responseKeys := map[string]struct{}{}
	collectRootFieldKeys(op.SelectionSet, simulateStateChangesField, opCtx.Doc.Fragments, map[string]bool{}, responseKeys)
	if count := len(responseKeys); count > limit {
		err := gqlerror.Errorf("operation selects %s %d times, which exceeds the limit of %d", simulateStateChangesField, count, limit)
		err.Extensions = map[string]interface{}{"code": errTooManySimulations}
		return err
	}
	return nil
}

// collectRootFieldKeys adds to keys the response key (alias, or the name when
// there is none) of every field named name in a root selection set, looking
// through inline fragments and fragment spreads. Fields that share a response
// key are merged and run once, so they count once. visitedFragments guards
// against a fragment that spreads itself.
func collectRootFieldKeys(set ast.SelectionSet, name string, fragments ast.FragmentDefinitionList, visitedFragments map[string]bool, keys map[string]struct{}) {
	for _, sel := range set {
		switch sel := sel.(type) {
		case *ast.Field:
			if sel.Name != name {
				continue
			}
			key := sel.Alias
			if key == "" {
				key = sel.Name
			}
			keys[key] = struct{}{}
		case *ast.InlineFragment:
			collectRootFieldKeys(sel.SelectionSet, name, fragments, visitedFragments, keys)
		case *ast.FragmentSpread:
			if visitedFragments[sel.Name] {
				continue
			}
			def := fragments.ForName(sel.Name)
			if def == nil {
				continue
			}
			visitedFragments[sel.Name] = true
			collectRootFieldKeys(def.SelectionSet, name, fragments, visitedFragments, keys)
			delete(visitedFragments, sel.Name)
		}
	}
}
