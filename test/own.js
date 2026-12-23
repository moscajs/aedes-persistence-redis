const test = require('node:test')
const persistence = require('../persistence.js')
const Redis = require('ioredis')
const mqemitterRedis = require('mqemitter-redis')
const { PromisifiedPersistence } = require('aedes-persistence/promisified.js')
const { once } = require('node:events')

// helpers
function sleep (sec) {
  return new Promise(resolve => setTimeout(resolve, sec * 1000))
}

async function setUpPersistence (t, id, persistenceOpts) {
  const emitter = mqemitterRedis()
  const instance = persistence(persistenceOpts)
  instance.broker = toBroker(id, emitter)
  if (!instance.ready) {
    await once(instance, 'ready')
  }
  t.diagnostic(`instance ${id} created`)
  const p = new PromisifiedPersistence(instance)
  return { instance: p, emitter, id }
}

function cleanUpPersistence (t, { instance, emitter, id }) {
  instance.destroy()
  emitter.close()
  t.diagnostic(`instance ${id} destroyed`)
}

function toBroker (id, emitter) {
  return {
    id,
    publish: emitter.emit.bind(emitter),
    subscribe: emitter.on.bind(emitter),
    unsubscribe: emitter.removeListener.bind(emitter)
  }
}

async function createDB () {
  const db = new Redis()
  await once(db, 'connect')
  await db.flushall()
  return db
}

async function cleanDB () {
  const db = await createDB()
  await db.disconnect()
}

const PACKET_KEY = 'packet:1:42'
const COUNT_KEY = `${PACKET_KEY}:offlineCount`
const PUBREL_KEY = 'outgoing:A:1:42'

// queues one packet with a matching subscription for each given client id
async function setUpOutgoing (t, qos, clientIds) {
  const db = await createDB()
  const p = await setUpPersistence(t, '1')
  t.after(() => {
    cleanUpPersistence(t, p)
    db.disconnect()
  })
  const packet = {
    cmd: 'publish',
    topic: 'hello',
    payload: 'world',
    qos,
    retain: false,
    brokerId: '1',
    brokerCounter: 42
  }
  const subs = clientIds.map(clientId => ({ clientId, topic: 'hello', qos }))
  await p.instance.outgoingEnqueueCombi(subs, packet)

  return {
    db,
    instance: p.instance,
    send: (client, messageId) => p.instance.outgoingUpdate(client, { ...packet, messageId }),
    pubrec: (client, messageId) => p.instance.outgoingUpdate(client, { cmd: 'pubrel', messageId }),
    clear: (client, messageId) => p.instance.outgoingClearMessageId(client, { messageId })
  }
}

// testing starts here
async function doTest () {
  test('external Redis conn', async t => {
    t.plan(1)
    const conn = await createDB(t)
    const p = await setUpPersistence(t, '1', {
      conn
    })
    conn.disconnect()
    t.assert.ok(true, 'redis disconnected')
    t.diagnostic('redis disconnected')
    cleanUpPersistence(t, p)
  })

  test('packet ttl', async t => {
    t.plan(1)
    await cleanDB()

    const p = await setUpPersistence(t, '1', {
      packetTTL () {
        return 1
      }
    })
    const instance = p.instance

    const subs = [{
      clientId: 'ttlTest',
      topic: 'hello',
      qos: 1
    }]
    const packet = {
      cmd: 'publish',
      topic: 'hello',
      payload: 'ttl test',
      qos: 1,
      retain: false,
      brokerId: instance.broker.id,
      brokerCounter: 42
    }
    await instance.outgoingEnqueueCombi(subs, packet)
    await sleep(2)
    const packets = await instance.outgoingStream({ id: 'ttlTest' }).toArray()
    const noPacket = (packets === undefined) || (packets[0] === undefined)
    t.assert.ok(noPacket, 'packet is gone')
    cleanUpPersistence(t, p)
  })

  test('outgoingUpdate doesn\'t clear packet ttl', async t => {
    t.plan(1)
    const db = await createDB()
    const p = await setUpPersistence(t, '1', {
      packetTTL () {
        return 1
      }
    })
    const instance = p.instance

    const client = {
      id: 'ttlTest'
    }
    const subs = [{
      clientId: client.id,
      topic: 'hello',
      qos: 1
    }]
    const packet = {
      cmd: 'publish',
      topic: 'hello',
      payload: 'ttl test',
      qos: 1,
      retain: false,
      brokerId: instance.broker.id,
      brokerCounter: 42,
      messageId: 123
    }

    await instance.outgoingEnqueueCombi(subs, packet)
    await instance.outgoingUpdate(client, packet)
    await sleep(2)
    const exists = await db.exists('packet:1:42')
    t.assert.ok(!exists, 'packet key should have expired')
    cleanUpPersistence(t, p)
    db.disconnect()
  })

  test('multiple persistences', async t => {
    t.plan(1)
    await cleanDB()
    const p1 = await setUpPersistence(t, '1')
    const p2 = await setUpPersistence(t, '2')
    const instance = p1.instance
    const instance2 = p2.instance

    const client = { id: 'multipleTest' }
    const subs = [{
      topic: 'hello',
      qos: 1
    }, {
      topic: 'hello/#',
      qos: 1
    }, {
      topic: 'matteo',
      qos: 1
    }]

    const expected = [{
      clientId: client.id,
      topic: 'hello/#',
      qos: 1,
      rh: undefined,
      rap: undefined,
      nl: undefined
    }, {
      clientId: client.id,
      topic: 'hello',
      qos: 1,
      rh: undefined,
      rap: undefined,
      nl: undefined
    }]

    await instance.addSubscriptions(client, subs)
    await sleep(2)
    const resubs = await instance2.subscriptionsByTopic('hello')
    t.assert.deepEqual(resubs, expected, 'received correct subs')

    cleanUpPersistence(t, p1)
    cleanUpPersistence(t, p2)
  })

  test('unknown cache key', async t => {
    t.plan(2)
    await cleanDB()

    const p = await setUpPersistence(t, '1')
    const instance = p.instance
    const client = { id: 'unknown_pubrec' }

    // packet with no brokerId
    const packet = {
      cmd: 'pubrec',
      topic: 'hello',
      qos: 2,
      retain: false
    }

    try {
      await instance.outgoingUpdate(client, packet)
    } catch (err) {
      t.assert.ok(err, 'error received')
      t.assert.equal(err.message, 'unknown key', 'Received unknown PUBREC')
    }
    cleanUpPersistence(t, p)
  })

  test('wills table de-duplicate', async t => {
    t.plan(1)
    await cleanDB()

    const p = await setUpPersistence(t, '1')
    const instance = p.instance
    const client = { id: 'willsTest' }

    const packet = {
      cmd: 'publish',
      topic: 'hello',
      payload: 'willsTest',
      qos: 1,
      retain: false,
      brokerId: instance.broker.id,
      brokerCounter: 42,
      messageId: 123
    }

    await instance.putWill(client, packet)
    await instance.putWill(client, packet)
    const wills = await instance.streamWill().toArray()
    t.assert.equal(wills.length, 1, 'should only be one will')
    cleanUpPersistence(t, p)
  })

  test('lrange delivers key with no value', async t => {
    t.plan(1)
    await cleanDB()
    const db = await createDB()
    const clientId = 'ghostClient'
    const listKey = 'outgoing:' + encodeURIComponent(clientId)
    // we just add a key to the list with no associated packet
    await db.rpush(listKey, 'ghostKey')

    const p = await setUpPersistence(t, 'ghost', { conn: db })
    const instance = p.instance
    const packets = []
    for await (const pkt of instance.outgoingStream({ id: clientId })) {
      packets.push(pkt)
    }
    t.assert.equal(packets.length, 0, 'no packets should be delivered')
    await db.del(listKey)
    cleanUpPersistence(t, p)
  })

  test('createWillStream delivers key with no value', async t => {
    t.plan(1)
    await cleanDB()
    const db = await createDB()
    await db.rpush('will', 'ghostWillKey')

    const p = await setUpPersistence(t, 'ghostWill', { conn: db })
    const instance = p.instance
    const wills = []
    for await (const will of instance.streamWill()) {
      wills.push(will)
    }
    t.assert.equal(wills.length, 0, 'geen wills gevonden als value ontbreekt')
    await db.del('will')
    cleanUpPersistence(t, p)
  })

  test('clearing a QoS 1 packet under two messageIds keeps it for other clients', async t => {
    t.plan(4)
    const a = { id: 'A' }
    const b = { id: 'B' }
    const { db, instance, send, clear } = await setUpOutgoing(t, 1, [a.id, b.id])

    await send(a, 1)
    await send(a, 2)
    await clear(a, 1)
    await clear(a, 2)

    const packets = await instance.outgoingStream(b).toArray()
    t.assert.equal(packets.length, 1, 'B still gets the packet')
    t.assert.equal(packets[0]?.payload, 'world', 'payload matches')
    t.assert.equal(await db.get(COUNT_KEY), '1', 'only B is counted')

    await send(b, 3)
    await clear(b, 3)
    t.assert.equal(await db.exists(PACKET_KEY, COUNT_KEY), 0, 'packet and counter are deleted')
  })

  test('clearing a QoS 2 packet under two messageIds keeps it for other clients', async t => {
    t.plan(2)
    const a = { id: 'A' }
    const b = { id: 'B' }
    const { db, instance, send, pubrec, clear } = await setUpOutgoing(t, 2, [a.id, b.id])

    await send(a, 1)
    await send(a, 2)
    await pubrec(a, 1)
    await clear(a, 1)
    await clear(a, 2)

    const packets = await instance.outgoingStream(b).toArray()
    t.assert.equal(packets.length, 1, 'B still gets the packet')
    t.assert.equal(await db.get(COUNT_KEY), '1', 'only B is counted')
  })

  test('a client with overlapping subscriptions is queued once', async t => {
    t.plan(3)
    const client = { id: 'A' }
    const { db, instance, send, clear } = await setUpOutgoing(t, 1, [client.id, client.id])

    const packets = await instance.outgoingStream(client).toArray()
    t.assert.equal(packets.length, 1, 'one copy is queued')
    t.assert.equal(await db.get(COUNT_KEY), '1', 'the client is counted once')

    await send(client, 1)
    await clear(client, 1)
    t.assert.deepEqual(await db.keys('*'), [], 'nothing is left')
  })

  // packet keys repeat when a broker with a fixed id restarts
  for (const [qos, name, leftover] of [
    [1, 'packet', PACKET_KEY],
    [2, 'packet', PACKET_KEY],
    [2, 'PUBREL', PUBREL_KEY]
  ]) {
    test(`QoS ${qos}: a leftover ${name} entry does not lower the counter twice`, async t => {
      t.plan(3)
      const a = { id: 'A' }
      const b = { id: 'B' }
      const { db, instance, send, pubrec, clear } = await setUpOutgoing(t, qos, [a.id, b.id])
      await db.lpush('outgoing:A', leftover)

      await send(a, 1)
      if (qos === 2) {
        await pubrec(a, 1)
      }
      await clear(a, 1)

      const packets = await instance.outgoingStream(b).toArray()
      t.assert.equal(packets.length, 1, 'B still gets the packet')
      t.assert.equal(await db.get(COUNT_KEY), '1', 'only B is counted')
      t.assert.equal(await db.llen('outgoing:A'), 0, 'A has nothing queued')
    })
  }

  test('clearing a missing packet does not create an empty key', async t => {
    t.plan(3)
    const client = { id: 'A' }
    const { db, send, clear } = await setUpOutgoing(t, 1, [client.id])

    await send(client, 1)
    await db.del(PACKET_KEY)

    t.assert.equal(await clear(client, 1), undefined, 'no packet is returned')
    t.assert.equal(await db.exists(''), 0, 'no empty key')
    t.assert.equal(await db.get(COUNT_KEY), '1', 'counter is unchanged')
  })

  test('QoS 2 flow deletes packet, counter and PUBREL', async t => {
    t.plan(1)
    const client = { id: 'A' }
    const { db, send, pubrec, clear } = await setUpOutgoing(t, 2, [client.id])

    await send(client, 1)
    await pubrec(client, 1)
    await clear(client, 1)

    t.assert.deepEqual(await db.keys('*'), [], 'nothing is left')
  })
}
doTest()
