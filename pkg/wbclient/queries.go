// Package wbclient provides GraphQL query definitions and builders
package wbclient

import (
	"fmt"
	"strings"
)

const (
	graphqlPath = "/graphql/query"

	// Default field sets for each type
	defaultTransactionFields = `
		hash
		resultCode
		feeCharged
		ledgerNumber
		ledgerCreatedAt
		isFeeBump
		ingestedAt
	`

	defaultOperationFields = `
		id
		type
		operationXdr
		resultCode
		successful
		ledgerNumber
		ledgerCreatedAt
		ingestedAt
	`

	defaultAccountFields = `
		address
	`

	// State change fragments for all concrete types.
	//
	// Fields whose GraphQL type differs across concrete types that share a name are aliased to
	// distinct response keys so the selection satisfies GraphQL's SameResponseShape rule:
	//   - tokenId is String! on BalanceChange/AllowanceChange and String elsewhere, so
	//     every occurrence is aliased per type;
	//   - flags is [AccountFlag!]! on AccountFlagsChange and [TrustlineFlag!] on
	//     BalanceAuthorizationChange, so both are aliased.
	// The JSON tags in pkg/wbclient/types/statechange.go match these aliases.
	stateChangeFragments = `
		__typename
		category
		reason
		ingestedAt
		ledgerCreatedAt
		ledgerNumber

		... on BalanceChange {
			balanceTokenId: tokenId
			amount
			toMuxedId
		}
		... on AccountCreatedChange {
			creatorAddress
		}
		... on AccountMergedChange {
			destinationAddress
		}
		... on SignerAddedChange {
			signerAddress
			newWeight
		}
		... on SignerUpdatedChange {
			signerAddress
			oldWeight
			newWeight
		}
		... on SignerRemovedChange {
			signerAddress
			oldWeight
		}
		... on ThresholdChange {
			threshold
			oldThreshold
			newThreshold
		}
		... on AccountFlagsChange {
			accountFlags: flags
		}
		... on HomeDomainSetChange {
			homeDomain
		}
		... on HomeDomainUpdatedChange {
			oldHomeDomain
			newHomeDomain
		}
		... on HomeDomainClearedChange {
			oldHomeDomain
		}
		... on DataEntryAddedChange {
			name
			value
		}
		... on DataEntryUpdatedChange {
			name
			oldValue
			newValue
		}
		... on DataEntryRemovedChange {
			name
			oldValue
		}
		... on AllowanceChange {
			allowanceTokenId: tokenId
			spender
			amount
			expirationLedger
		}
		... on TrustlineAddedChange {
			trustlineAddedTokenId: tokenId
			liquidityPoolId
			limit
		}
		... on TrustlineUpdatedChange {
			trustlineUpdatedTokenId: tokenId
			liquidityPoolId
			oldLimit
			newLimit
		}
		... on TrustlineRemovedChange {
			trustlineRemovedTokenId: tokenId
			liquidityPoolId
		}
		... on BalanceAuthorizationChange {
			balanceAuthTokenId: tokenId
			liquidityPoolId
			balanceAuthFlags: flags
		}
		... on BlendSupplyChange {
			blendSupplyTokenId: tokenId
			amount
			poolId
		}
		... on BlendCollateralChange {
			blendCollateralTokenId: tokenId
			amount
			poolId
		}
		... on BlendDebtChange {
			blendDebtTokenId: tokenId
			amount
			poolId
		}
		... on BlendAuctionChange {
			poolId
			auctionType
			fillPercent
			counterparty
			lot { assetContractId amount }
			bid { assetContractId amount }
		}
		... on BlendEmissionsClaimChange {
			blendEmissionsTokenId: tokenId
			amount
			poolId
		}
		... on BlendBackstopEmissionsClaimChange {
			amount
		}
		... on BlendBackstopChange {
			amount
			poolId
		}
		... on BlendBackstopQueueChange {
			amount
			poolId
		}
	`

	// blendReserveFields are the pool-wide reserve catalog fields shared by BlendPool.reserves.
	blendReserveFields = `
		assetContractId
		tokenName
		tokenSymbol
		tokenDecimals
		enabled
		utilization
		supplyApy
		borrowApy
		emissionsSupplyApr
		emissionsBorrowApr
		suppliedTokens
		borrowedTokens
		suppliedUsd
		borrowedUsd
		cFactor
		lFactor
		priceUsd
	`

	// blendPoolFields are the fields of BlendPool, including its nested reserves.
	blendPoolFields = `
		address
		name
		version
		status
		oracleContractId
		backstopRate
		maxPositions
		suppliedUsd
		borrowedUsd
		backstopUsd
		interestApy
		netApy
		admin
		inRewardZone
		reserves {
			` + blendReserveFields + `
		}
	`

	// blendReservePositionFields are the fields of BlendReservePosition.
	blendReservePositionFields = `
		assetContractId
		tokenName
		tokenSymbol
		tokenDecimals
		suppliedTokens
		collateralTokens
		borrowedTokens
		suppliedUsd
		borrowedUsd
		supplyApy
		borrowApy
		emissionsSupplyApr
		emissionsBorrowApr
		interestEarned
		interestPaid
		emissionsEarnedBlnd
		emissionsEarnedUsd
		priceUsd
	`

	// blendAccountPositionsFields are the fields of BlendAccountPositions, including nested
	// pool/reserve positions, backstop positions, queued withdrawals, and active auctions.
	blendAccountPositionsFields = `
		pools {
			poolAddress
			poolName
			usdValue
			suppliedUsd
			borrowedUsd
			netApy
			claimedBlnd
			reserves {
				` + blendReservePositionFields + `
			}
		}
		backstop {
			poolAddress
			poolName
			version
			shares
			lpTokens
			usdValue
			q4w {
				amount
				expiration
				lpTokens
				usdValue
			}
			emissionsEarnedBlnd
			emissionsEarnedUsd
		}
		backstopClaimed {
			version
			lpTokens
		}
		activeAuctions {
			poolAddress
			poolName
			auctionType
			startBlock
			bid {
				assetContractId
				amount
			}
			lot {
				assetContractId
				amount
			}
		}
	`
)

// buildTransactionByHashQuery builds the GraphQL query for fetching a transaction by hash
func buildTransactionByHashQuery(fields []string) string {
	fieldList := buildFieldList(fields, defaultTransactionFields)
	return fmt.Sprintf(`
		query TransactionByHash($hash: String!) {
			transactionByHash(hash: $hash) {
				%s
			}
		}
	`, fieldList)
}

// buildAccountByAddressQuery builds the GraphQL query for fetching an account by address
func buildAccountByAddressQuery(fields []string) string {
	fieldList := buildFieldList(fields, defaultAccountFields)
	return fmt.Sprintf(`
		query AccountByAddress($address: String!) {
			accountByAddress(address: $address) {
				%s
			}
		}
	`, fieldList)
}

// buildOperationByIDQuery builds the GraphQL query for fetching an operation by ID
func buildOperationByIDQuery(fields []string) string {
	fieldList := buildFieldList(fields, defaultOperationFields)
	return fmt.Sprintf(`
		query OperationByID($id: Int64!) {
			operationById(id: $id) {
				%s
			}
		}
	`, fieldList)
}

// buildAccountTransactionsQuery builds the GraphQL query for fetching an account's transactions with pagination
func buildAccountTransactionsQuery(fields []string) string {
	fieldList := buildFieldList(fields, defaultTransactionFields)
	return fmt.Sprintf(`
		query AccountTransactions($address: String!, $since: Time, $until: Time, $first: Int, $after: String, $last: Int, $before: String) {
			accountByAddress(address: $address) {
				transactions(since: $since, until: $until, first: $first, after: $after, last: $last, before: $before) {
					edges {
						node {
							%s
						}
						cursor
					}
					pageInfo {
						startCursor
						endCursor
						hasNextPage
						hasPreviousPage
					}
				}
			}
		}
	`, fieldList)
}

// buildAccountOperationsQuery builds the GraphQL query for fetching an account's operations with pagination
func buildAccountOperationsQuery(fields []string) string {
	fieldList := buildFieldList(fields, defaultOperationFields)
	return fmt.Sprintf(`
		query AccountOperations($address: String!, $since: Time, $until: Time, $first: Int, $after: String, $last: Int, $before: String) {
			accountByAddress(address: $address) {
				operations(since: $since, until: $until, first: $first, after: $after, last: $last, before: $before) {
					edges {
						node {
							%s
						}
						cursor
					}
					pageInfo {
						startCursor
						endCursor
						hasNextPage
						hasPreviousPage
					}
				}
			}
		}
	`, fieldList)
}

// buildAccountStateChangesQuery builds the GraphQL query for fetching an account's state changes with pagination
// Supports optional filtering by transaction hash and/or operation ID
func buildAccountStateChangesQuery() string {
	return fmt.Sprintf(`
		query AccountStateChanges($address: String!, $filter: AccountStateChangeFilterInput, $since: Time, $until: Time, $first: Int, $after: String, $last: Int, $before: String) {
			accountByAddress(address: $address) {
				stateChanges(filter: $filter, since: $since, until: $until, first: $first, after: $after, last: $last, before: $before) {
					edges {
						node {
							%s
						}
						cursor
					}
					pageInfo {
						startCursor
						endCursor
						hasNextPage
						hasPreviousPage
					}
				}
			}
		}
	`, stateChangeFragments)
}

// buildTransactionOperationsQuery builds the GraphQL query for fetching a transaction's operations with pagination
func buildTransactionOperationsQuery(fields []string) string {
	fieldList := buildFieldList(fields, defaultOperationFields)
	return fmt.Sprintf(`
		query TransactionOperations($hash: String!, $first: Int, $after: String, $last: Int, $before: String) {
			transactionByHash(hash: $hash) {
				operations(first: $first, after: $after, last: $last, before: $before) {
					edges {
						node {
							%s
						}
						cursor
					}
					pageInfo {
						startCursor
						endCursor
						hasNextPage
						hasPreviousPage
					}
				}
			}
		}
	`, fieldList)
}

// buildTransactionStateChangesQuery builds the GraphQL query for fetching a transaction's state changes with pagination
func buildTransactionStateChangesQuery() string {
	return fmt.Sprintf(`
		query TransactionStateChanges($hash: String!, $first: Int, $after: String, $last: Int, $before: String) {
			transactionByHash(hash: $hash) {
				stateChanges(first: $first, after: $after, last: $last, before: $before) {
					edges {
						node {
							%s
						}
						cursor
					}
					pageInfo {
						startCursor
						endCursor
						hasNextPage
						hasPreviousPage
					}
				}
			}
		}
	`, stateChangeFragments)
}

// buildOperationStateChangesQuery builds the GraphQL query for fetching an operation's state changes with pagination
func buildOperationStateChangesQuery() string {
	return fmt.Sprintf(`
		query OperationStateChanges($id: Int64!, $first: Int, $after: String, $last: Int, $before: String) {
			operationById(id: $id) {
				stateChanges(first: $first, after: $after, last: $last, before: $before) {
					edges {
						node {
							%s
						}
						cursor
					}
					pageInfo {
						startCursor
						endCursor
						hasNextPage
						hasPreviousPage
					}
				}
			}
		}
	`, stateChangeFragments)
}

// buildAccountTransactionsWithOpsAndStateChangesQuery fetches an account's transactions with that account's
// operations and state changes embedded per edge, in one call.
func buildAccountTransactionsWithOpsAndStateChangesQuery() string {
	return fmt.Sprintf(`
		query AccountTransactionsWithOpsAndStateChanges($address: String!, $since: Time, $until: Time, $first: Int, $after: String, $last: Int, $before: String) {
			accountByAddress(address: $address) {
				transactions(since: $since, until: $until, first: $first, after: $after, last: $last, before: $before) {
					edges {
						node {
							%s
						}
						operations {
							%s
						}
						stateChanges {
							%s
						}
						cursor
					}
					pageInfo {
						startCursor
						endCursor
						hasNextPage
						hasPreviousPage
					}
				}
			}
		}
	`, strings.TrimSpace(defaultTransactionFields), strings.TrimSpace(defaultOperationFields), stateChangeFragments)
}

// balanceFragments contains GraphQL fragments for all concrete balance types
const balanceFragments = `
		__typename
		balance
		tokenId
		tokenType
		... on NativeBalance {
			minimumBalance
			buyingLiabilities
			sellingLiabilities
			numSubentries
			lastModifiedLedger
		}
		... on TrustlineBalance {
			code
			issuer
			assetType
			limit
			buyingLiabilities
			sellingLiabilities
			lastModifiedLedger
			isAuthorized
			isAuthorizedToMaintainLiabilities
		}
		... on SACBalance {
			code
			issuer
			decimals
			isAuthorized
			isClawbackEnabled
		}
		... on SEP41Balance {
			name
			symbol
			decimals
			lastModifiedLedger
		}
		... on LiquidityPoolBalance {
			reserves {
				asset
				amount
			}
			lastModifiedLedger
		}
	`

// buildAccountBalancesQuery builds the GraphQL query for fetching account balances.
func buildAccountBalancesQuery() string {
	return fmt.Sprintf(`
		query GetAccountBalances($address: String!, $first: Int, $after: String, $last: Int, $before: String) {
			accountByAddress(address: $address) {
				balances(first: $first, after: $after, last: $last, before: $before) {
					edges {
						node {
							%s
						}
						cursor
					}
					pageInfo {
						startCursor
						endCursor
						hasNextPage
						hasPreviousPage
					}
				}
			}
		}
	`, balanceFragments)
}

// buildBlendPoolsQuery builds the GraphQL query for fetching a page of the Blend v2 pool catalog.
func buildBlendPoolsQuery() string {
	return fmt.Sprintf(`
		query BlendPools($first: Int, $after: String) {
			blendPools(first: $first, after: $after) {
				edges {
					node {
						%s
					}
					cursor
				}
				pageInfo {
					startCursor
					endCursor
					hasNextPage
					hasPreviousPage
				}
			}
		}
	`, blendPoolFields)
}

// buildBlendPoolQuery builds the GraphQL query for fetching one Blend v2 pool by address.
func buildBlendPoolQuery() string {
	return fmt.Sprintf(`
		query BlendPool($address: String!) {
			blendPool(address: $address) {
				%s
			}
		}
	`, blendPoolFields)
}

// buildAccountBlendPositionsQuery builds the GraphQL query for fetching an account's Blend v2
// lending, collateral, and backstop positions.
func buildAccountBlendPositionsQuery() string {
	return fmt.Sprintf(`
		query AccountBlendPositions($address: String!) {
			accountByAddress(address: $address) {
				blendPositions {
					%s
				}
			}
		}
	`, blendAccountPositionsFields)
}

// simulatedStateChangeFragments selects every simulated state change type.
// Fields are aliased as in stateChangeFragments, so both decode to the same keys.
const simulatedStateChangeFragments = `
		__typename
		category
		reason
		accountAddress
		operationIndex

		... on SimulatedBalanceChange {
			balanceTokenId: tokenId
			amount
			toMuxedId
		}
		... on SimulatedAccountCreatedChange {
			creatorAddress
		}
		... on SimulatedAccountMergedChange {
			destinationAddress
		}
		... on SimulatedSignerAddedChange {
			signerAddress
			newWeight
		}
		... on SimulatedSignerUpdatedChange {
			signerAddress
			oldWeight
			newWeight
		}
		... on SimulatedSignerRemovedChange {
			signerAddress
			oldWeight
		}
		... on SimulatedThresholdChange {
			threshold
			oldThreshold
			newThreshold
		}
		... on SimulatedAccountFlagsChange {
			accountFlags: flags
		}
		... on SimulatedHomeDomainSetChange {
			homeDomain
		}
		... on SimulatedHomeDomainUpdatedChange {
			oldHomeDomain
			newHomeDomain
		}
		... on SimulatedHomeDomainClearedChange {
			oldHomeDomain
		}
		... on SimulatedDataEntryAddedChange {
			name
			value
		}
		... on SimulatedDataEntryUpdatedChange {
			name
			oldValue
			newValue
		}
		... on SimulatedDataEntryRemovedChange {
			name
			oldValue
		}
		... on SimulatedAllowanceChange {
			allowanceTokenId: tokenId
			spender
			amount
			expirationLedger
		}
		... on SimulatedTrustlineAddedChange {
			trustlineAddedTokenId: tokenId
			liquidityPoolId
			limit
		}
		... on SimulatedTrustlineUpdatedChange {
			trustlineUpdatedTokenId: tokenId
			liquidityPoolId
			oldLimit
			newLimit
		}
		... on SimulatedTrustlineRemovedChange {
			trustlineRemovedTokenId: tokenId
			liquidityPoolId
		}
		... on SimulatedBalanceAuthorizationChange {
			balanceAuthTokenId: tokenId
			liquidityPoolId
			balanceAuthFlags: flags
		}
`

// buildSimulateStateChangesQuery builds the GraphQL query for simulating a transaction's state changes
func buildSimulateStateChangesQuery() string {
	return fmt.Sprintf(`
		query SimulateStateChanges($transactionXdr: String!, $tokenIds: [String!]) {
			simulateStateChanges(transactionXdr: $transactionXdr, tokenIds: $tokenIds) {
				latestLedger
				stateChanges {
					%s
				}
				tokens {
					tokenId
					code
					issuer
					name
					symbol
					decimals
				}
				authEntries
			}
		}
	`, simulatedStateChangeFragments)
}

// Queries returns every GraphQL document this client sends, keyed by its operation name.
// Builders that accept a caller-supplied field set are invoked with their defaults, exactly as
// the client methods do when the caller passes none.
//
// It exists so the server-side guards (schema validation, complexity budgeting) measure the
// documents the SDK actually ships rather than hand-maintained copies of them.
func Queries() map[string]string {
	return map[string]string{
		"TransactionByHash":                         buildTransactionByHashQuery(nil),
		"AccountByAddress":                          buildAccountByAddressQuery(nil),
		"OperationByID":                             buildOperationByIDQuery(nil),
		"AccountTransactions":                       buildAccountTransactionsQuery(nil),
		"AccountOperations":                         buildAccountOperationsQuery(nil),
		"TransactionOperations":                     buildTransactionOperationsQuery(nil),
		"AccountBalances":                           buildAccountBalancesQuery(),
		"AccountStateChanges":                       buildAccountStateChangesQuery(),
		"TransactionStateChanges":                   buildTransactionStateChangesQuery(),
		"OperationStateChanges":                     buildOperationStateChangesQuery(),
		"AccountTransactionsWithOpsAndStateChanges": buildAccountTransactionsWithOpsAndStateChangesQuery(),
		"BlendPools":                                buildBlendPoolsQuery(),
		"BlendPool":                                 buildBlendPoolQuery(),
		"AccountBlendPositions":                     buildAccountBlendPositionsQuery(),
		"SimulateStateChanges":                      buildSimulateStateChangesQuery(),
	}
}

// buildFieldList constructs a field list string from a slice of field names
// If fields is nil or empty, returns the defaultFields
func buildFieldList(fields []string, defaultFields string) string {
	if len(fields) == 0 {
		return strings.TrimSpace(defaultFields)
	}

	return strings.Join(fields, "\n\t\t\t\t")
}
