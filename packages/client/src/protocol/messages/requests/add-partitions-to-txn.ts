/**
 * AddPartitionsToTxn Request (API Key 24)
 *
 * Used to add partitions to a transaction before sending messages.
 * Must be called before producing to any new partition within a transaction.
 *
 * Supports v0-v3:
 * - v0-v2: non-flexible encoding
 * - v3: flexible encoding
 *
 * v4+ is for brokers only (batched transactions, VerifyOnly), as the schema says: "Versions 3 and below will be
 * exclusively used by clients and versions 4 and above will be used by brokers". A Kafka 4.0+ coordinator takes v4+
 * as a client of transaction version 2 (KIP-890 part 2), which fails at transaction.version 0 (UNSUPPORTED_VERSION)
 * and needs CLUSTER_ACTION on a cluster with an authorizer. Transaction version 2 clients do not send this request:
 * Produce v12 and TxnOffsetCommit v5 add the partitions implicitly.
 */

import type { IEncoder } from '@/protocol/primitives/index.js'
import { ApiKey, isFlexibleVersion } from '@/protocol/messages/api-keys.js'

export interface AddPartitionsToTxnTopic {
	/** Topic name */
	name: string
	/** Partitions to add to the transaction */
	partitions: number[]
}

export interface AddPartitionsToTxnRequest {
	/** The transactional ID */
	transactionalId: string
	/** Current producer ID */
	producerId: bigint
	/** Current producer epoch */
	producerEpoch: number
	/** Topics and partitions to add to the transaction */
	topics: AddPartitionsToTxnTopic[]
}

/**
 * Supported API versions for AddPartitionsToTxn request
 */
export const ADD_PARTITIONS_TO_TXN_VERSIONS = { min: 0, max: 3 }

export function encodeAddPartitionsToTxnRequest(
	encoder: IEncoder,
	version: number,
	request: AddPartitionsToTxnRequest
): void {
	if (version < ADD_PARTITIONS_TO_TXN_VERSIONS.min || version > ADD_PARTITIONS_TO_TXN_VERSIONS.max) {
		throw new Error(`Unsupported AddPartitionsToTxn version: ${version}`)
	}

	const flexible = isFlexibleVersion(ApiKey.AddPartitionsToTxn, version)

	if (flexible) {
		// v3: flexible encoding
		encoder.writeCompactString(request.transactionalId)
		encoder.writeInt64(request.producerId)
		encoder.writeInt16(request.producerEpoch)
		encoder.writeCompactArray(request.topics, (t, enc) => {
			enc.writeCompactString(t.name)
			enc.writeCompactArray(t.partitions, (p, penc) => {
				penc.writeInt32(p)
			})
			enc.writeEmptyTaggedFields()
		})
		encoder.writeEmptyTaggedFields()
	} else {
		// v0-v2: non-flexible encoding
		encoder.writeString(request.transactionalId)
		encoder.writeInt64(request.producerId)
		encoder.writeInt16(request.producerEpoch)
		encoder.writeArray(request.topics, (t, enc) => {
			enc.writeString(t.name)
			enc.writeArray(t.partitions, (p, penc) => {
				penc.writeInt32(p)
			})
		})
	}
}
