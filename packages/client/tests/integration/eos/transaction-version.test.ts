import { afterAll, beforeAll, describe, expect, it } from 'vitest'
import { createServer } from 'node:net'

import { GenericContainer, Wait, type StartedTestContainer } from 'testcontainers'

import { KafkaClient } from '@/client/index.js'
import { codec } from '@/codec.js'
import { ApiKey } from '@/protocol/messages/api-keys.js'
import { topic } from '@/topic.js'

import { getLogLevel } from '../helpers/kafka.js'
import { uniqueName } from '../helpers/testkit.js'

// Kafka 4.0 is the first release with the transaction.version feature (KIP-890). A new 4.0 cluster finalizes it
// at 2; clusters upgraded from 3.x (or formatted with --feature transaction.version=0) stay at 0, where the
// transaction log can only hold records of the original format.
const APACHE_KAFKA_IMAGE = 'apache/kafka:4.0.0'

type TransactionVersion = 0 | 2

type KafkaRuntime = {
	container: StartedTestContainer
	brokers: string
}

async function startKafka(transactionVersion: TransactionVersion): Promise<KafkaRuntime> {
	const advertisedHost = process.env.TESTCONTAINERS_HOST_OVERRIDE ?? 'localhost'
	const hostPort = await getFreePort()

	const container = await new GenericContainer(APACHE_KAFKA_IMAGE)
		.withHostname('broker')
		.withExposedPorts({ container: hostPort, host: hostPort })
		.withEnvironment({
			KAFKA_NODE_ID: '1',
			KAFKA_LISTENER_SECURITY_PROTOCOL_MAP: 'CONTROLLER:PLAINTEXT,PLAINTEXT:PLAINTEXT,PLAINTEXT_HOST:PLAINTEXT',
			KAFKA_ADVERTISED_LISTENERS: `PLAINTEXT_HOST://${advertisedHost}:${hostPort},PLAINTEXT://broker:19092`,
			KAFKA_PROCESS_ROLES: 'broker,controller',
			KAFKA_CONTROLLER_QUORUM_VOTERS: '1@broker:29093',
			KAFKA_LISTENERS: `CONTROLLER://:29093,PLAINTEXT_HOST://:${hostPort},PLAINTEXT://:19092`,
			KAFKA_INTER_BROKER_LISTENER_NAME: 'PLAINTEXT',
			KAFKA_CONTROLLER_LISTENER_NAMES: 'CONTROLLER',
			CLUSTER_ID: '4L6g3nShT-eMCtK--X86sw',
			KAFKA_OFFSETS_TOPIC_REPLICATION_FACTOR: '1',
			KAFKA_GROUP_INITIAL_REBALANCE_DELAY_MS: '0',
			KAFKA_TRANSACTION_STATE_LOG_MIN_ISR: '1',
			KAFKA_TRANSACTION_STATE_LOG_REPLICATION_FACTOR: '1',
			KAFKA_LOG_DIRS: '/tmp/kraft-combined-logs',
		})
		.withWaitStrategy(Wait.forAll([Wait.forListeningPorts(), Wait.forLogMessage(/Kafka Server started/)]))
		.withStartupTimeout(120_000)
		.start()

	try {
		const features = ['/opt/kafka/bin/kafka-features.sh', '--bootstrap-server', 'broker:19092']
		if (transactionVersion !== 2) {
			const downgrade = await container.exec([
				...features,
				'downgrade',
				'--feature',
				`transaction.version=${transactionVersion}`,
			])
			if (downgrade.exitCode !== 0) {
				throw new Error(`Failed to downgrade transaction.version: ${downgrade.output}`)
			}
		}
		// The controller finalizes the level; wait until the broker serves it before any transaction starts.
		const finalized = new RegExp(
			`Feature: transaction\\.version\\s.*FinalizedVersionLevel: ${transactionVersion}\\s`
		)
		const deadline = Date.now() + 30_000
		for (;;) {
			const described = await container.exec([...features, 'describe'])
			if (finalized.test(described.output)) break
			if (Date.now() > deadline) {
				throw new Error(`transaction.version is not finalized at ${transactionVersion}:\n${described.output}`)
			}
			await new Promise(resolve => setTimeout(resolve, 500))
		}
	} catch (error) {
		await container.stop()
		throw error
	}

	return { container, brokers: `${advertisedHost}:${hostPort}` }
}

async function getFreePort(): Promise<number> {
	return await new Promise((resolve, reject) => {
		const server = createServer()
		server.unref()
		server.on('error', reject)
		server.listen(0, () => {
			const address = server.address()
			if (!address || typeof address === 'string') {
				server.close(() => reject(new Error('Failed to allocate a free port')))
				return
			}
			const { port } = address
			server.close(err => (err ? reject(err) : resolve(port)))
		})
	})
}

// AddPartitionsToTxn v4+ is for brokers only: a 4.0 coordinator takes it as a client of transaction version 2,
// which a transaction log at transaction.version=0 cannot record ("Attempted to write a non-default
// clientTransactionVersion at version 0", answered with UNSUPPORTED_VERSION). The client stays at v3, which every
// transaction.version accepts.
describe.concurrent.each([0, 2] as const)('EOS (integration) - Kafka 4.0 with transaction.version=%i', version => {
	let runtime: KafkaRuntime

	beforeAll(async () => {
		runtime = await startKafka(version)
	}, 300_000)

	afterAll(async () => {
		await runtime?.container.stop()
	}, 60_000)

	it('commits and aborts transactions, sending AddPartitionsToTxn at a client version', async () => {
		const client = new KafkaClient({
			brokers: [runtime.brokers],
			clientId: `it-tx-version-${version}`,
			logLevel: getLogLevel(),
		})
		await client.connect()

		try {
			const topicName = uniqueName(`it-tx-version-${version}`)
			const testTopic = topic<string>(topicName, { value: codec.string() })
			await client.createTopics([{ name: topicName, numPartitions: 1, replicationFactor: 1 }])

			const producer = client.producer({
				transactionalId: uniqueName('tx'),
				retries: 3,
				retryBackoffMs: 100,
			})

			try {
				await producer.transaction(async tx => {
					await tx.send(testTopic, { value: 'first' })
				})
				const handle = await producer.beginTransaction()
				await handle.send(testTopic, { value: 'aborted' })
				await handle.abort()
				await producer.transaction(async tx => {
					await tx.send(testTopic, { value: 'second' })
				})
			} finally {
				await producer.disconnect()
			}

			const consumer = client.consumer({
				groupId: uniqueName('it-tx-version-group'),
				autoOffsetReset: 'earliest',
				isolationLevel: 'read_committed',
			})
			const received: string[] = []
			// Bounded below the test timeout, so a missing record fails the assertion and still reaches cleanup.
			const deadline = setTimeout(() => consumer.stop(), 30_000)
			await consumer.runEach(
				testTopic,
				async message => {
					received.push(message.value)
					if (received.length === 2) consumer.stop()
				},
				{ autoCommit: false }
			)
			clearTimeout(deadline)

			expect(received).toEqual(['first', 'second'])

			// The broker offers up to v5; the client stops at v3, the last version for clients. Checked after the
			// transactions so that a client sending v4 fails above, with the broker's UNSUPPORTED_VERSION.
			const broker = await client.cluster.getAnyBroker()
			expect(broker.getApiVersions().get(ApiKey.AddPartitionsToTxn)?.max).toBeGreaterThanOrEqual(4)
			expect(broker.getApiVersion(ApiKey.AddPartitionsToTxn)).toBe(3)
		} finally {
			await client.disconnect()
		}
	}, 60_000)
})
