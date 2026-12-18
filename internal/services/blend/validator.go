// Package blend implements the BLEND v2 lending protocol's on-chain
// interface classification: matching candidate WASM signatures against the
// Blend Pool and Backstop contract interfaces.
package blend

import (
	"context"

	"github.com/jackc/pgx/v5"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/stellar/go-stellar-sdk/network"
	"github.com/stellar/go-stellar-sdk/support/log"
	"github.com/stellar/go-stellar-sdk/xdr"

	"github.com/stellar/wallet-backend/internal/data"
	"github.com/stellar/wallet-backend/internal/indexer/types"
	"github.com/stellar/wallet-backend/internal/services"
	"github.com/stellar/wallet-backend/internal/services/wasmspec"
)

// ProtocolID is the identifier stored in protocols.protocol_id and
// protocol_wasms.protocol_id for every Blend v2 contract, whether it
// implements the Pool or the Backstop interface. The two interfaces are
// distinguished internally (see role below) but share one protocol_id
// because downstream JOINs only need "is this a Blend contract".
const ProtocolID = "BLEND"

// role distinguishes which Blend v2 contract interface a wasm implements.
// Deliberately 1-indexed so the zero value (an uninitialized role, e.g. from
// a map miss handled incorrectly) never aliases a real role.
type role int

const (
	rolePool role = iota + 1
	roleBackstop
)

// blndTokenAddress returns the C-address of the BLND Stellar Asset Contract
// for the given network passphrase. Blend v2 (pool, backstop, and the BLND
// SAC) is deployed byte-identically on pubnet and testnet. On the standalone
// network (passphrase "Standalone Network ; February 2017", used by the
// integration test suite), BLND is the classic asset "BLND:<master
// G-address>" issued by the network's master account (keypair.Root of the
// passphrase), so its SAC address is a deterministic function of the
// passphrase and is pinned here as a constant. Any other passphrase
// (futurenet, a custom network, etc.) has no known BLND SAC, so callers get
// the empty string and must degrade gracefully — mirrored on the
// ContractMetadataService nil-degradation pattern used throughout this
// package.
func blndTokenAddress(networkPassphrase string) string {
	switch networkPassphrase {
	case network.PublicNetworkPassphrase:
		return "CD25MNVTZDL4Y3XBCPCJXGXATV5WUHHOWMYFF4YBEGU5FCPGMYTVG5JY"
	case network.TestNetworkPassphrase:
		return "CB22KRA3YZVCNCQI64JQ5WE7UY2VAV7WFLK6A2JN3HEX56T2EDAFO7QF"
	case "Standalone Network ; February 2017":
		return "CDYLJJT2VBKY55ZK57MTMKAVRCRPQMYB4YJ7JFFARMSJZ73I5CMCITSU"
	default:
		return ""
	}
}

// BackstopVersion names the Blend deployment a backstop contract belongs to.
// Mirrors the GraphQL BlendVersion enum values.
type BackstopVersion string

const (
	// BackstopVersionV2 is the original Blend v2 deployment.
	BackstopVersionV2 BackstopVersion = "V2"
	// BackstopVersionV2_1 is the 2026-09-30 redeploy that pairs the unchanged
	// v2 backstop WASM with the patched Comet v1.1 LP token.
	BackstopVersionV2_1 BackstopVersion = "V2_1"
)

// BackstopPin is one pinned Blend backstop contract on a network.
type BackstopPin struct {
	Address string
	Version BackstopVersion
}

// BackstopPins returns the pinned Blend backstop contracts for the network
// passphrase, newest deployment first. Blend v2 and v2.1 run side by side:
// the v2.1 redeploy copied no state, v2 depositors keep their positions and
// can still claim accrued emissions, and the emitter still drips to v2 until
// its queued swap executes. Both backstops are therefore indexed.
//
// The backstop-derived tables (blend_backstop_positions, blend_backstop_pools,
// the backstop-source rows of blend_emissions, blend_pools.in_reward_zone) key
// their rows on pool and/or user; a pool belongs to exactly one backstop
// (blend_pools.backstop_contract_id), which keeps the two deployments apart.
// blend_backstop_claimed carries the backstop id in its key. Because Blend
// contracts are classified by WASM-interface match, any contract deployed
// from the backstop WASM would otherwise be tracked and could write
// pool/user-keyed rows; folding backstop-shaped state only from pinned
// addresses closes that hole.
//
// On the standalone network the integration suite deploys one backstop from
// the master account (keypair.Root of the passphrase) with a fixed salt, so
// its address is a deterministic function of the passphrase and is pinned
// here as V2_1 (the suite deploys the Comet v1.1 LP token). Any other
// passphrase (futurenet, a custom network) has no known backstop and returns
// nil; on such networks all backstop-shaped state is dropped.
//
// A future emitter swap or redeploy adds a pin at the front of the list and
// a BackstopVersion value; nothing else in the backend names a backstop.
func BackstopPins(networkPassphrase string) []BackstopPin {
	switch networkPassphrase {
	case network.PublicNetworkPassphrase:
		return []BackstopPin{
			{Address: "CCS4AZ5ORM6VLLPJTJUFRNXWBMHOO3L5WHHRPL2ZMILE35ZDMQFHOQMJ", Version: BackstopVersionV2_1},
			{Address: "CAQQR5SWBXKIGZKPBZDH3KM5GQ5GUTPKB7JAFCINLZBC5WXPJKRG3IM7", Version: BackstopVersionV2},
		}
	case network.TestNetworkPassphrase:
		return []BackstopPin{
			{Address: "CBGSFY6NR5TSCQJH5EGVMCFTHLZBCAO7YPIW426WSD46V3TESPA3U6DI", Version: BackstopVersionV2_1},
			{Address: "CBDVWXT433PRVTUNM56C3JREF3HIZHRBA64NB2C3B2UNCKIS65ZYCLZA", Version: BackstopVersionV2},
		}
	case "Standalone Network ; February 2017":
		return []BackstopPin{
			{Address: "CARICDGXKY6NZVNAHW5UHWUTOUB4QP4RL2B6PUN4BTPQZ6LC4RGPARED", Version: BackstopVersionV2_1},
		}
	default:
		return nil
	}
}

// BackstopVersionOf returns the deployment version of a pinned backstop
// address on the network, or ("", false) when the address is not pinned.
func BackstopVersionOf(networkPassphrase, backstopAddress string) (BackstopVersion, bool) {
	for _, pin := range BackstopPins(networkPassphrase) {
		if pin.Address == backstopAddress {
			return pin.Version, true
		}
	}
	return "", false
}

// pinnedBackstopSet returns the pinned backstop addresses as a set, for the
// processor's per-event and per-entry gating.
func pinnedBackstopSet(networkPassphrase string) map[string]struct{} {
	pins := BackstopPins(networkPassphrase)
	out := make(map[string]struct{}, len(pins))
	for _, pin := range pins {
		out[pin.Address] = struct{}{}
	}
	return out
}

// poolWasmHashes are the executable WASM hashes accepted as Blend pools,
// mapped to a human-readable version. The Blend pool factories deploy every
// pool from this WASM, on every network, so a contract whose spec matches
// poolRequiredFunctions is classified as a pool only when its hash is listed
// here. A Blend pool release with a new WASM needs its hash added here.
// Keys are lowercase hex, the form every WasmCandidate.Hash carries.
var poolWasmHashes = map[string]string{
	"a41fc53d6753b6c04eb15b021c55052366a4c8e0e21bc72700f461264ec1350e": "Blend v2 / v2.1 pool",
}

// poolRequiredFunctions defines the Blend v2 Pool contract's required
// functions. A contract must implement all of these with the exact
// signatures specified to be classified as a Blend pool.
var poolRequiredFunctions = []wasmspec.FunctionSpec{
	{
		Name:            "get_config",
		ExpectedInputs:  []wasmspec.InputSpec{},
		ExpectedOutputs: []string{"UDT"}, // PoolConfig
	},
	{
		Name:            "get_reserve",
		ExpectedInputs:  []wasmspec.InputSpec{{Name: "asset", TypeName: "Address"}},
		ExpectedOutputs: []string{"UDT"}, // Reserve
	},
	{
		Name:            "get_positions",
		ExpectedInputs:  []wasmspec.InputSpec{{Name: "address", TypeName: "Address"}},
		ExpectedOutputs: []string{"UDT"}, // Positions
	},
	{
		Name: "submit",
		ExpectedInputs: []wasmspec.InputSpec{
			{Name: "from", TypeName: "Address"},
			{Name: "spender", TypeName: "Address"},
			{Name: "to", TypeName: "Address"},
			{Name: "requests", TypeName: "Vec"}, // Vec<Request>
		},
		ExpectedOutputs: []string{"UDT"}, // Positions
	},
	{
		Name: "flash_loan",
		ExpectedInputs: []wasmspec.InputSpec{
			{Name: "from", TypeName: "Address"},
			{Name: "flash_loan", TypeName: "UDT"}, // FlashLoan
			{Name: "requests", TypeName: "Vec"},   // Vec<Request>
		},
		ExpectedOutputs: []string{"UDT"}, // Positions
	},
	{
		Name:            "bad_debt",
		ExpectedInputs:  []wasmspec.InputSpec{{Name: "user", TypeName: "Address"}},
		ExpectedOutputs: []string{},
	},
}

// backstopRequiredFunctions defines the Blend v2 Backstop contract's
// required functions. A contract must implement all of these with the exact
// signatures specified to be classified as the Blend backstop.
var backstopRequiredFunctions = []wasmspec.FunctionSpec{
	{
		Name: "deposit",
		ExpectedInputs: []wasmspec.InputSpec{
			{Name: "from", TypeName: "Address"},
			{Name: "pool_address", TypeName: "Address"},
			{Name: "amount", TypeName: "i128"},
		},
		ExpectedOutputs: []string{"i128"},
	},
	{
		Name: "queue_withdrawal",
		ExpectedInputs: []wasmspec.InputSpec{
			{Name: "from", TypeName: "Address"},
			{Name: "pool_address", TypeName: "Address"},
			{Name: "amount", TypeName: "i128"},
		},
		ExpectedOutputs: []string{"UDT"}, // Q4W
	},
	{
		Name: "dequeue_withdrawal",
		ExpectedInputs: []wasmspec.InputSpec{
			{Name: "from", TypeName: "Address"},
			{Name: "pool_address", TypeName: "Address"},
			{Name: "amount", TypeName: "i128"},
		},
		ExpectedOutputs: []string{},
	},
	{
		Name: "withdraw",
		ExpectedInputs: []wasmspec.InputSpec{
			{Name: "from", TypeName: "Address"},
			{Name: "pool_address", TypeName: "Address"},
			{Name: "amount", TypeName: "i128"},
		},
		ExpectedOutputs: []string{"i128"},
	},
	{
		Name: "claim",
		ExpectedInputs: []wasmspec.InputSpec{
			{Name: "from", TypeName: "Address"},
			{Name: "pool_addresses", TypeName: "Vec"}, // Vec<Address>
			{Name: "min_lp_tokens_out", TypeName: "i128"},
		},
		ExpectedOutputs: []string{"i128"},
	},
	{
		Name: "draw",
		ExpectedInputs: []wasmspec.InputSpec{
			{Name: "pool_address", TypeName: "Address"},
			{Name: "amount", TypeName: "i128"},
			{Name: "to", TypeName: "Address"},
		},
		ExpectedOutputs: []string{},
	},
	{
		Name: "donate",
		ExpectedInputs: []wasmspec.InputSpec{
			{Name: "from", TypeName: "Address"},
			{Name: "pool_address", TypeName: "Address"},
			{Name: "amount", TypeName: "i128"},
		},
		ExpectedOutputs: []string{},
	},
}

// matchPoolSpec is the pure Blend Pool signature check. Suitable for unit
// testing in isolation; production callers reach this via Validator.Validate.
func matchPoolSpec(contractSpec []xdr.ScSpecEntry) bool {
	return wasmspec.Match(contractSpec, poolRequiredFunctions)
}

// matchBackstopSpec is the pure Blend Backstop signature check. Suitable for
// unit testing in isolation; production callers reach this via
// Validator.Validate.
func matchBackstopSpec(contractSpec []xdr.ScSpecEntry) bool {
	return wasmspec.Match(contractSpec, backstopRequiredFunctions)
}

// Validator is Blend's implementation of services.ProtocolValidator. It
// signature-checks candidate WASMs against the Pool and Backstop interfaces.
// Classification makes no RPC call and writes no Blend rows: blend_pools and
// the other Blend tables are written by the processor from ledger entries and
// contract events.
type Validator struct {
	// classificationFailures counts pool-spec matches whose hash is not in
	// poolWasmHashes. Nil disables the count.
	classificationFailures *prometheus.CounterVec
}

var _ services.ProtocolValidator = (*Validator)(nil)

// NewValidator constructs a Blend validator. classificationFailures is the
// wallet_ingestion_wasm_classification_failures_total counter; it may be nil.
func NewValidator(classificationFailures *prometheus.CounterVec) *Validator {
	return &Validator{classificationFailures: classificationFailures}
}

// ProtocolID returns the identifier this validator classifies contracts as.
func (v *Validator) ProtocolID() string { return ProtocolID }

// Match runs the Blend Pool and Backstop signature checks over each
// candidate WASM. See the services.ProtocolValidator godoc for the
// framework-level contract.
func (v *Validator) Match(candidates []services.WasmCandidate) map[types.HashBytea]struct{} {
	roles := v.matchCandidates(candidates)
	out := make(map[types.HashBytea]struct{}, len(roles))
	for h := range roles {
		out[h] = struct{}{}
	}
	return out
}

// Prefetch returns an empty plan: Blend classification resolves nothing via
// RPC.
func (v *Validator) Prefetch(context.Context, services.RPCService, []services.WasmCandidate, map[types.HashBytea]struct{}, []services.ContractCandidate) (any, error) {
	return nil, nil
}

// Apply writes nothing. The processor creates each blend_pools row from the
// pool's instance ledger entry.
func (v *Validator) Apply(context.Context, pgx.Tx, map[types.HashBytea]struct{}, []services.ContractCandidate, any, *data.Models) error {
	return nil
}

// matchCandidates runs the Blend Pool and Backstop signature checks against
// each candidate's pre-extracted spec entries, recording which interface (if
// any) it matched. A pool-spec match counts only when the hash is in
// poolWasmHashes; otherwise the candidate is logged, counted, and left
// unclassified by Blend (it is not tried against the backstop interface).
func (v *Validator) matchCandidates(candidates []services.WasmCandidate) map[types.HashBytea]role {
	matched := map[types.HashBytea]role{}
	for _, cand := range candidates {
		if len(cand.SpecEntries) == 0 {
			continue
		}
		switch {
		case matchPoolSpec(cand.SpecEntries):
			if _, listed := poolWasmHashes[cand.Hash.String()]; !listed {
				log.Warnf("blend: wasm %s matches the Blend pool interface but is not a listed Blend pool WASM; not classified as Blend", cand.Hash)
				if v.classificationFailures != nil {
					v.classificationFailures.WithLabelValues(ProtocolID, "unlisted_pool_hash").Inc()
				}
				continue
			}
			matched[cand.Hash] = rolePool
		case matchBackstopSpec(cand.SpecEntries):
			matched[cand.Hash] = roleBackstop
		}
	}
	return matched
}
