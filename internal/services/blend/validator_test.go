package blend

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"testing"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/stellar/go-stellar-sdk/network"
	"github.com/stellar/go-stellar-sdk/xdr"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	indexerTypes "github.com/stellar/wallet-backend/internal/indexer/types"
	"github.com/stellar/wallet-backend/internal/services"
)

// spec-building fixtures ----------------------------------------------------

func createScSpecFunctionEntry(name string, inputs []xdr.ScSpecFunctionInputV0, outputs []xdr.ScSpecTypeDef) xdr.ScSpecEntry {
	funcName := xdr.ScSymbol(name)
	funcV0 := &xdr.ScSpecFunctionV0{
		Name:    funcName,
		Inputs:  inputs,
		Outputs: outputs,
	}
	return xdr.ScSpecEntry{
		Kind:       xdr.ScSpecEntryKindScSpecEntryFunctionV0,
		FunctionV0: funcV0,
	}
}

func createFunctionInput(name string, typeDef xdr.ScSpecTypeDef) xdr.ScSpecFunctionInputV0 {
	return xdr.ScSpecFunctionInputV0{Name: name, Type: typeDef}
}

func createScSpecTypeDef(scType xdr.ScSpecType) xdr.ScSpecTypeDef {
	return xdr.ScSpecTypeDef{Type: scType}
}

var (
	addressType = createScSpecTypeDef(xdr.ScSpecTypeScSpecTypeAddress)
	i128Type    = createScSpecTypeDef(xdr.ScSpecTypeScSpecTypeI128)
	u32Type     = createScSpecTypeDef(xdr.ScSpecTypeScSpecTypeU32)
	stringType  = createScSpecTypeDef(xdr.ScSpecTypeScSpecTypeString)
	vecType     = createScSpecTypeDef(xdr.ScSpecTypeScSpecTypeVec)
	udtType     = createScSpecTypeDef(xdr.ScSpecTypeScSpecTypeUdt)
)

// fullPoolSpec returns the 6 required Blend v2 Pool functions with their
// exact on-chain signatures (verified against the deployed pubnet/testnet
// pool wasm).
func fullPoolSpec() []xdr.ScSpecEntry {
	return []xdr.ScSpecEntry{
		createScSpecFunctionEntry("get_config", nil, []xdr.ScSpecTypeDef{udtType}),
		createScSpecFunctionEntry("get_reserve",
			[]xdr.ScSpecFunctionInputV0{createFunctionInput("asset", addressType)},
			[]xdr.ScSpecTypeDef{udtType},
		),
		createScSpecFunctionEntry("get_positions",
			[]xdr.ScSpecFunctionInputV0{createFunctionInput("address", addressType)},
			[]xdr.ScSpecTypeDef{udtType},
		),
		createScSpecFunctionEntry("submit",
			[]xdr.ScSpecFunctionInputV0{
				createFunctionInput("from", addressType),
				createFunctionInput("spender", addressType),
				createFunctionInput("to", addressType),
				createFunctionInput("requests", vecType),
			},
			[]xdr.ScSpecTypeDef{udtType},
		),
		createScSpecFunctionEntry("flash_loan",
			[]xdr.ScSpecFunctionInputV0{
				createFunctionInput("from", addressType),
				createFunctionInput("flash_loan", udtType),
				createFunctionInput("requests", vecType),
			},
			[]xdr.ScSpecTypeDef{udtType},
		),
		createScSpecFunctionEntry("bad_debt",
			[]xdr.ScSpecFunctionInputV0{createFunctionInput("user", addressType)},
			nil,
		),
	}
}

// fullBackstopSpec returns the 7 required Blend v2 Backstop functions with
// their exact on-chain signatures (verified against the deployed
// pubnet/testnet backstop wasm).
func fullBackstopSpec() []xdr.ScSpecEntry {
	return []xdr.ScSpecEntry{
		createScSpecFunctionEntry("deposit",
			[]xdr.ScSpecFunctionInputV0{
				createFunctionInput("from", addressType),
				createFunctionInput("pool_address", addressType),
				createFunctionInput("amount", i128Type),
			},
			[]xdr.ScSpecTypeDef{i128Type},
		),
		createScSpecFunctionEntry("queue_withdrawal",
			[]xdr.ScSpecFunctionInputV0{
				createFunctionInput("from", addressType),
				createFunctionInput("pool_address", addressType),
				createFunctionInput("amount", i128Type),
			},
			[]xdr.ScSpecTypeDef{udtType},
		),
		createScSpecFunctionEntry("dequeue_withdrawal",
			[]xdr.ScSpecFunctionInputV0{
				createFunctionInput("from", addressType),
				createFunctionInput("pool_address", addressType),
				createFunctionInput("amount", i128Type),
			},
			nil,
		),
		createScSpecFunctionEntry("withdraw",
			[]xdr.ScSpecFunctionInputV0{
				createFunctionInput("from", addressType),
				createFunctionInput("pool_address", addressType),
				createFunctionInput("amount", i128Type),
			},
			[]xdr.ScSpecTypeDef{i128Type},
		),
		createScSpecFunctionEntry("claim",
			[]xdr.ScSpecFunctionInputV0{
				createFunctionInput("from", addressType),
				createFunctionInput("pool_addresses", vecType),
				createFunctionInput("min_lp_tokens_out", i128Type),
			},
			[]xdr.ScSpecTypeDef{i128Type},
		),
		createScSpecFunctionEntry("draw",
			[]xdr.ScSpecFunctionInputV0{
				createFunctionInput("pool_address", addressType),
				createFunctionInput("amount", i128Type),
				createFunctionInput("to", addressType),
			},
			nil,
		),
		createScSpecFunctionEntry("donate",
			[]xdr.ScSpecFunctionInputV0{
				createFunctionInput("from", addressType),
				createFunctionInput("pool_address", addressType),
				createFunctionInput("amount", i128Type),
			},
			nil,
		),
	}
}

// sep41LikeSpec returns a SEP-41 token interface spec — used to prove Blend's
// matchers don't false-positive on an unrelated protocol.
func sep41LikeSpec() []xdr.ScSpecEntry {
	return []xdr.ScSpecEntry{
		createScSpecFunctionEntry("balance",
			[]xdr.ScSpecFunctionInputV0{createFunctionInput("id", addressType)},
			[]xdr.ScSpecTypeDef{i128Type},
		),
		createScSpecFunctionEntry("allowance",
			[]xdr.ScSpecFunctionInputV0{
				createFunctionInput("from", addressType),
				createFunctionInput("spender", addressType),
			},
			[]xdr.ScSpecTypeDef{i128Type},
		),
		createScSpecFunctionEntry("decimals", nil, []xdr.ScSpecTypeDef{u32Type}),
		createScSpecFunctionEntry("name", nil, []xdr.ScSpecTypeDef{stringType}),
		createScSpecFunctionEntry("symbol", nil, []xdr.ScSpecTypeDef{stringType}),
		createScSpecFunctionEntry("transfer",
			[]xdr.ScSpecFunctionInputV0{
				createFunctionInput("from", addressType),
				createFunctionInput("to", addressType),
				createFunctionInput("amount", i128Type),
			},
			nil,
		),
	}
}

// removeFunction returns a copy of spec with the named function entry
// dropped, simulating a contract that's missing one required function.
func removeFunction(spec []xdr.ScSpecEntry, name string) []xdr.ScSpecEntry {
	out := make([]xdr.ScSpecEntry, 0, len(spec))
	for _, entry := range spec {
		if entry.FunctionV0 != nil && string(entry.FunctionV0.Name) == name {
			continue
		}
		out = append(out, entry)
	}
	return out
}

// signature-matching tests ---------------------------------------------------

func TestMatchPoolSpec(t *testing.T) {
	t.Run("matches the full pool interface", func(t *testing.T) {
		assert.True(t, matchPoolSpec(fullPoolSpec()))
	})

	t.Run("does not match the backstop interface", func(t *testing.T) {
		assert.False(t, matchPoolSpec(fullBackstopSpec()))
	})

	t.Run("does not match a SEP-41 token interface", func(t *testing.T) {
		assert.False(t, matchPoolSpec(sep41LikeSpec()))
	})

	t.Run("does not match when flash_loan is missing", func(t *testing.T) {
		assert.False(t, matchPoolSpec(removeFunction(fullPoolSpec(), "flash_loan")))
	})

	t.Run("does not match when get_config is missing", func(t *testing.T) {
		assert.False(t, matchPoolSpec(removeFunction(fullPoolSpec(), "get_config")))
	})

	t.Run("still matches with extra unrelated functions present", func(t *testing.T) {
		spec := fullPoolSpec()
		spec = append(spec, createScSpecFunctionEntry("propose_admin",
			[]xdr.ScSpecFunctionInputV0{createFunctionInput("new_admin", addressType)}, nil))
		assert.True(t, matchPoolSpec(spec))
	})
}

func TestMatchBackstopSpec(t *testing.T) {
	t.Run("matches the full backstop interface", func(t *testing.T) {
		assert.True(t, matchBackstopSpec(fullBackstopSpec()))
	})

	t.Run("does not match the pool interface", func(t *testing.T) {
		assert.False(t, matchBackstopSpec(fullPoolSpec()))
	})

	t.Run("does not match a SEP-41 token interface", func(t *testing.T) {
		assert.False(t, matchBackstopSpec(sep41LikeSpec()))
	})

	t.Run("does not match when donate is missing", func(t *testing.T) {
		assert.False(t, matchBackstopSpec(removeFunction(fullBackstopSpec(), "donate")))
	})
}

// real-wasm tests -------------------------------------------------------------

func wasmTestdataDir() string {
	_, filename, _, _ := runtime.Caller(0)
	return filepath.Join(filepath.Dir(filename), "testdata")
}

func loadTestWasm(t *testing.T, filename string) []byte {
	t.Helper()
	wasmBytes, err := os.ReadFile(filepath.Join(wasmTestdataDir(), filename))
	require.NoError(t, err, "reading test wasm file %s", filename)
	return wasmBytes
}

// TestValidator_RealWasm exercises the signature matchers against the actual
// Blend v2 pool and backstop WASMs fetched from mainnet (pubnet and testnet
// are byte-identical deployments), guarding against the synthetic spec
// fixtures above silently drifting from the real on-chain interface.
func TestValidator_RealWasm(t *testing.T) {
	ctx := context.Background()
	extractor := services.NewWasmSpecExtractor()
	defer func() { require.NoError(t, extractor.Close(ctx)) }()

	t.Run("pool wasm validates as pool, not backstop", func(t *testing.T) {
		wasmBytes := loadTestWasm(t, "blend_pool_v2.wasm")
		specs, err := extractor.ExtractSpec(ctx, wasmBytes)
		require.NoError(t, err)
		assert.True(t, matchPoolSpec(specs), "pool contract should validate as a Blend pool")
		assert.False(t, matchBackstopSpec(specs), "pool contract should not validate as the Blend backstop")
	})

	t.Run("pool wasm hash is in poolWasmHashes and classifies as Blend", func(t *testing.T) {
		wasmBytes := loadTestWasm(t, "blend_pool_v2.wasm")
		sum := sha256.Sum256(wasmBytes)
		hash := hex.EncodeToString(sum[:])
		assert.Contains(t, poolWasmHashes, hash, "the pool fixture's hash must be a listed Blend pool WASM")

		specs, err := extractor.ExtractSpec(ctx, wasmBytes)
		require.NoError(t, err)
		matched := NewValidator(nil).Match([]services.WasmCandidate{
			{Hash: indexerTypes.HashBytea(hash), Bytecode: wasmBytes, SpecEntries: specs},
		})
		assert.Equal(t, map[indexerTypes.HashBytea]struct{}{indexerTypes.HashBytea(hash): {}}, matched)
	})

	t.Run("backstop wasm validates as backstop, not pool", func(t *testing.T) {
		wasmBytes := loadTestWasm(t, "blend_backstop_v2.wasm")
		specs, err := extractor.ExtractSpec(ctx, wasmBytes)
		require.NoError(t, err)
		assert.True(t, matchBackstopSpec(specs), "backstop contract should validate as the Blend backstop")
		assert.False(t, matchPoolSpec(specs), "backstop contract should not validate as a Blend pool")
	})
}

// blndTokenAddress tests ------------------------------------------------------

func TestBlndTokenAddress(t *testing.T) {
	assert.Equal(t, "CD25MNVTZDL4Y3XBCPCJXGXATV5WUHHOWMYFF4YBEGU5FCPGMYTVG5JY", blndTokenAddress(network.PublicNetworkPassphrase))
	assert.Equal(t, "CB22KRA3YZVCNCQI64JQ5WE7UY2VAV7WFLK6A2JN3HEX56T2EDAFO7QF", blndTokenAddress(network.TestNetworkPassphrase))
	assert.Equal(t, "CDYLJJT2VBKY55ZK57MTMKAVRCRPQMYB4YJ7JFFARMSJZ73I5CMCITSU", blndTokenAddress("Standalone Network ; February 2017"))
	assert.Empty(t, blndTokenAddress(network.FutureNetworkPassphrase))
	assert.Empty(t, blndTokenAddress("some custom standalone network"))
}

func TestBackstopPins(t *testing.T) {
	testCases := []struct {
		name       string
		passphrase string
		want       []BackstopPin
	}{
		{
			name:       "pubnet",
			passphrase: network.PublicNetworkPassphrase,
			want: []BackstopPin{
				{Address: "CCS4AZ5ORM6VLLPJTJUFRNXWBMHOO3L5WHHRPL2ZMILE35ZDMQFHOQMJ", Version: BackstopVersionV2_1},
				{Address: "CAQQR5SWBXKIGZKPBZDH3KM5GQ5GUTPKB7JAFCINLZBC5WXPJKRG3IM7", Version: BackstopVersionV2},
			},
		},
		{
			name:       "testnet",
			passphrase: network.TestNetworkPassphrase,
			want: []BackstopPin{
				{Address: "CBGSFY6NR5TSCQJH5EGVMCFTHLZBCAO7YPIW426WSD46V3TESPA3U6DI", Version: BackstopVersionV2_1},
				{Address: "CBDVWXT433PRVTUNM56C3JREF3HIZHRBA64NB2C3B2UNCKIS65ZYCLZA", Version: BackstopVersionV2},
			},
		},
		{
			name:       "standalone",
			passphrase: "Standalone Network ; February 2017",
			want: []BackstopPin{
				{Address: "CARICDGXKY6NZVNAHW5UHWUTOUB4QP4RL2B6PUN4BTPQZ6LC4RGPARED", Version: BackstopVersionV2_1},
			},
		},
		{name: "futurenet", passphrase: network.FutureNetworkPassphrase, want: nil},
		{name: "custom", passphrase: "some custom standalone network", want: nil},
	}
	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			assert.Equal(t, tc.want, BackstopPins(tc.passphrase))
		})
	}
}

func TestBackstopVersionOf(t *testing.T) {
	v, ok := BackstopVersionOf(network.PublicNetworkPassphrase, "CAQQR5SWBXKIGZKPBZDH3KM5GQ5GUTPKB7JAFCINLZBC5WXPJKRG3IM7")
	assert.True(t, ok)
	assert.Equal(t, BackstopVersionV2, v)

	v, ok = BackstopVersionOf(network.PublicNetworkPassphrase, "CCS4AZ5ORM6VLLPJTJUFRNXWBMHOO3L5WHHRPL2ZMILE35ZDMQFHOQMJ")
	assert.True(t, ok)
	assert.Equal(t, BackstopVersionV2_1, v)

	_, ok = BackstopVersionOf(network.TestNetworkPassphrase, "CAQQR5SWBXKIGZKPBZDH3KM5GQ5GUTPKB7JAFCINLZBC5WXPJKRG3IM7")
	assert.False(t, ok, "a pubnet pin is not pinned on testnet")

	_, ok = BackstopVersionOf(network.FutureNetworkPassphrase, "CAQQR5SWBXKIGZKPBZDH3KM5GQ5GUTPKB7JAFCINLZBC5WXPJKRG3IM7")
	assert.False(t, ok)
}

// Validator construction tests ------------------------------------------------

func TestNewValidator(t *testing.T) {
	v := NewValidator(nil)
	require.NotNil(t, v)
	assert.Equal(t, ProtocolID, v.ProtocolID())
}

// Match tests --------------------------------------------------------------------

// listedPoolHash is the Blend v2 / v2.1 pool WASM hash, the one entry in
// poolWasmHashes.
const listedPoolHash = indexerTypes.HashBytea("a41fc53d6753b6c04eb15b021c55052366a4c8e0e21bc72700f461264ec1350e")

func newFailureCounter() *prometheus.CounterVec {
	return prometheus.NewCounterVec(prometheus.CounterOpts{Name: "test_wasm_classification_failures_total"}, []string{"protocol_id", "reason"})
}

func TestValidator_Match_ClaimsPoolAndBackstopHashes(t *testing.T) {
	v := NewValidator(nil)

	poolHash := listedPoolHash
	backstopHash := indexerTypes.HashBytea("aa")

	matched := v.Match([]services.WasmCandidate{
		{Hash: poolHash, SpecEntries: fullPoolSpec()},
		{Hash: backstopHash, SpecEntries: fullBackstopSpec()},
	})
	assert.Equal(t, map[indexerTypes.HashBytea]struct{}{poolHash: {}, backstopHash: {}}, matched,
		"both Blend interfaces are claimed under the single BLEND protocol id")
}

func TestValidator_Match_NoMatch(t *testing.T) {
	v := NewValidator(nil)
	matched := v.Match([]services.WasmCandidate{
		{Hash: indexerTypes.HashBytea("aabb"), SpecEntries: sep41LikeSpec()},
	})
	assert.Empty(t, matched)
}

func TestValidator_Match_PoolWasmHashes(t *testing.T) {
	unlistedHash := indexerTypes.HashBytea("bb")

	t.Run("pool spec with an unlisted hash is not claimed and is counted", func(t *testing.T) {
		failures := newFailureCounter()
		matched := NewValidator(failures).Match([]services.WasmCandidate{
			{Hash: unlistedHash, SpecEntries: fullPoolSpec()},
		})
		assert.Empty(t, matched)
		assert.Equal(t, 1.0, testutil.ToFloat64(failures.WithLabelValues(ProtocolID, "unlisted_pool_hash")))
	})

	t.Run("pool spec with an unlisted hash is not claimed as the backstop either", func(t *testing.T) {
		spec := fullPoolSpec()
		spec = append(spec, fullBackstopSpec()...)
		matched := NewValidator(nil).Match([]services.WasmCandidate{
			{Hash: unlistedHash, SpecEntries: spec},
		})
		assert.Empty(t, matched)
	})

	t.Run("pool spec with the listed hash is claimed", func(t *testing.T) {
		failures := newFailureCounter()
		matched := NewValidator(failures).Match([]services.WasmCandidate{
			{Hash: listedPoolHash, SpecEntries: fullPoolSpec()},
		})
		assert.Equal(t, map[indexerTypes.HashBytea]struct{}{listedPoolHash: {}}, matched)
		assert.Zero(t, testutil.CollectAndCount(failures))
	})

	t.Run("listed hash in upper case is claimed", func(t *testing.T) {
		upper := indexerTypes.HashBytea(strings.ToUpper(string(listedPoolHash)))
		matched := NewValidator(nil).Match([]services.WasmCandidate{
			{Hash: upper, SpecEntries: fullPoolSpec()},
		})
		assert.Equal(t, map[indexerTypes.HashBytea]struct{}{upper: {}}, matched)
	})

	t.Run("backstop spec is claimed whatever its hash", func(t *testing.T) {
		failures := newFailureCounter()
		matched := NewValidator(failures).Match([]services.WasmCandidate{
			{Hash: unlistedHash, SpecEntries: fullBackstopSpec()},
		})
		assert.Equal(t, map[indexerTypes.HashBytea]struct{}{unlistedHash: {}}, matched)
		assert.Zero(t, testutil.CollectAndCount(failures))
	})
}

// TestValidator_PrefetchApply_NoSideEffects pins that classifying Blend
// contracts makes no RPC call and writes nothing: the RPC mock has no
// expectations, Prefetch returns an empty plan, and Apply succeeds with a nil
// transaction and nil models. blend_pools rows come from the processor only.
func TestValidator_PrefetchApply_NoSideEffects(t *testing.T) {
	ctx := context.Background()
	v := NewValidator(nil)
	poolHash := listedPoolHash
	candidates := []services.WasmCandidate{{Hash: poolHash, SpecEntries: fullPoolSpec()}}
	contracts := []services.ContractCandidate{
		{ContractID: indexerTypes.HashBytea("11"), WasmHash: poolHash},
		{ContractID: indexerTypes.HashBytea("22"), WasmHash: indexerTypes.HashBytea("dd"), KnownProtocolID: ProtocolID},
	}

	matched := v.Match(candidates)
	require.Equal(t, map[indexerTypes.HashBytea]struct{}{poolHash: {}}, matched)

	plan, err := v.Prefetch(ctx, services.NewRPCServiceMock(t), candidates, matched, contracts)
	require.NoError(t, err)
	assert.Nil(t, plan)
	require.NoError(t, v.Apply(ctx, nil, matched, contracts, plan, nil))
}
