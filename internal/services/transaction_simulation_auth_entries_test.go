package services

import (
	"context"
	"testing"

	"github.com/stellar/go-stellar-sdk/keypair"
	"github.com/stellar/go-stellar-sdk/network"
	"github.com/stellar/go-stellar-sdk/txnbuild"
	"github.com/stellar/go-stellar-sdk/xdr"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/stellar/wallet-backend/internal/entities"
)

func TestTransactionSimulationService_SimulateStateChanges_authEntries(t *testing.T) {
	from := keypair.MustRandom().Address()
	txXDR := nativeSACTransferXDR(t, from)

	fromAccountID := xdr.MustAddress(from)
	recorded := []xdr.SorobanAuthorizationEntry{{
		Credentials: xdr.SorobanCredentials{
			Type: xdr.SorobanCredentialsTypeSorobanCredentialsAddress,
			Address: &xdr.SorobanAddressCredentials{
				Address:   xdr.ScAddress{Type: xdr.ScAddressTypeScAddressTypeAccount, AccountId: &fromAccountID},
				Nonce:     7,
				Signature: xdr.ScVal{Type: xdr.ScValTypeScvVoid},
			},
		},
		RootInvocation: xdr.SorobanAuthorizedInvocation{
			Function: xdr.SorobanAuthorizedFunction{
				Type: xdr.SorobanAuthorizedFunctionTypeSorobanAuthorizedFunctionTypeContractFn,
				ContractFn: &xdr.InvokeContractArgs{
					ContractAddress: xdr.ScAddress{Type: xdr.ScAddressTypeScAddressTypeContract, ContractId: &xdr.ContractId{1}},
					FunctionName:    "transfer",
				},
			},
		},
	}}

	tests := []struct {
		name    string
		results []entities.RPCSimulateHostFunctionResult
		want    []xdr.SorobanAuthorizationEntry
	}{
		{"returns the entries RPC reported", []entities.RPCSimulateHostFunctionResult{{Auth: recorded}}, recorded},
		{"returns none when RPC reported no result", nil, nil},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			rpcMock := &RPCServiceMock{}
			rpcMock.On("SimulateTransaction", txXDR, entities.RPCResourceConfig{}, entities.RPCAuthModeRecordAllowNonRoot).
				Return(entities.RPCSimulateTransactionResult{
					LatestLedger:   2900148,
					MinResourceFee: "100",
					Results:        tt.results,
				}, nil).Once()

			svc, err := NewTransactionSimulationService(rpcMock, nil, network.TestNetworkPassphrase, nil)
			require.NoError(t, err)

			result, err := svc.SimulateStateChanges(context.Background(), txXDR)
			require.NoError(t, err)
			assert.Equal(t, tt.want, result.AuthEntries)
			rpcMock.AssertExpectations(t)
		})
	}
}

func TestTransactionSimulationService_SimulateStateChanges_authMode(t *testing.T) {
	from := keypair.MustRandom().Address()
	noAuthXDR := nativeSACTransferXDR(t, from)

	var envelope xdr.TransactionEnvelope
	require.NoError(t, xdr.SafeUnmarshalBase64(noAuthXDR, &envelope))
	invoke := envelope.Operations()[0].Body.MustInvokeHostFunctionOp()
	auth := []xdr.SorobanAuthorizationEntry{{
		Credentials: xdr.SorobanCredentials{Type: xdr.SorobanCredentialsTypeSorobanCredentialsSourceAccount},
		RootInvocation: xdr.SorobanAuthorizedInvocation{Function: xdr.SorobanAuthorizedFunction{
			Type:       xdr.SorobanAuthorizedFunctionTypeSorobanAuthorizedFunctionTypeContractFn,
			ContractFn: invoke.HostFunction.InvokeContract,
		}},
	}}
	withAuthXDR := buildTxXDRFrom(t, from, &txnbuild.InvokeHostFunction{HostFunction: invoke.HostFunction, Auth: auth})
	restoreXDR := buildTxXDRFrom(t, from, &txnbuild.RestoreFootprint{})

	tests := []struct {
		name  string
		txXDR string
		want  entities.RPCAuthMode
	}{
		{"a contract call with no auth also records auth a nested call requires", noAuthXDR, entities.RPCAuthModeRecordAllowNonRoot},
		{"a contract call that carries auth is left to RPC", withAuthXDR, entities.RPCAuthModeDefault},
		{"another Soroban operation is left to RPC", restoreXDR, entities.RPCAuthModeDefault},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			rpcMock := &RPCServiceMock{}
			rpcMock.On("SimulateTransaction", tt.txXDR, entities.RPCResourceConfig{}, tt.want).
				Return(entities.RPCSimulateTransactionResult{LatestLedger: 2900148, MinResourceFee: "100"}, nil).Once()

			svc, err := NewTransactionSimulationService(rpcMock, nil, network.TestNetworkPassphrase, nil)
			require.NoError(t, err)

			_, err = svc.SimulateStateChanges(context.Background(), tt.txXDR)
			require.NoError(t, err)
			rpcMock.AssertExpectations(t)
		})
	}
}
