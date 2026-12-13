const test = require('node:test');
const assert = require('node:assert/strict');
const Module = require('node:module');
const path = require('node:path');

const database = new Map();
const originalLoad = Module._load;

function formatRecord(messageId, values) {
  return {
    measured_at_text: values[1],
    ch1_voltage_mv: values[2], ch1_current_ma: values[3],
    ch2_voltage_mv: values[4], ch2_current_ma: values[5],
    ch3_voltage_mv: values[6], ch3_current_ma: values[7],
    ch4_voltage_mv: values[8], ch4_current_ma: values[9],
  };
}

Module._load = function patchedLoad(request, parent, isMain) {
  if (request === 'mysql2/promise') {
    return {
      async createConnection() {
        return {
          async query() { return [[], []]; },
          async execute(sql, params) {
            if (sql.includes('INSERT INTO mfc_history')) {
              const id = params[0];
              if (database.has(id)) {
                const error = new Error('Duplicate entry');
                error.code = 'ER_DUP_ENTRY';
                error.errno = 1062;
                throw error;
              }
              database.set(id, formatRecord(id, params));
              return [{ affectedRows: 1 }, []];
            }
            if (sql.includes('SELECT') && sql.includes('FROM mfc_history')) {
              return [[database.get(params[0])].filter(Boolean), []];
            }
            throw new Error(`Unexpected SQL in test: ${sql}`);
          },
          async end() {},
        };
      },
    };
  }
  return originalLoad.call(this, request, parent, isMain);
};

const handlerPath = path.join(__dirname, '..', 'api', 'mfc', 'ingest.js');
const handler = require(handlerPath);
const helpers = handler._helpers;
Module._load = originalLoad;

function makeResponse() {
  return {
    statusCode: 200,
    headers: {},
    body: null,
    setHeader(name, value) { this.headers[name.toLowerCase()] = value; },
    status(code) { this.statusCode = code; return this; },
    json(body) { this.body = body; return this; },
  };
}

function makeRequest(body, authorization = 'Bearer test-secret', method = 'POST') {
  return {
    method,
    headers: { authorization },
    body,
  };
}

function samplePayload(overrides = {}) {
  return {
    device: 'DESTRO_MFC',
    device_id: 'MFC-DAQ-001',
    record_id: 'MFC-DAQ-001-A12BCDEF-1',
    timestamp: '2026-12-13T20:00:00+07:00',
    channels: [1, 2, 3, 4].map((channel) => ({
      channel,
      voltage_mV: 120 + channel,
      current_mA: channel === 2 ? null : 0.125 + channel,
    })),
    ...overrides,
  };
}

test('timestamp ISO WIB menjadi DATETIME WIB tanpa bergeser', () => {
  assert.equal(helpers.toWIBDateTime('2026-12-13T20:00:00+07:00'), '2026-12-13 20:00:00');
});

test('ID dari perangkat dipakai persis dan dibatasi formatnya', () => {
  const result = helpers.resolveMessageId(samplePayload(), '2026-12-13 20:00:00', [], 'MFC-DAQ-001');
  assert.equal(result.messageId, 'MFC-DAQ-001-A12BCDEF-1');
  assert.equal(result.idSource, 'device');
  assert.match(helpers.resolveMessageId({ record_id: 'bad id' }, '', [], null).error, /record_id/);
});

test('channel harus lengkap, unik, dan numerik', () => {
  assert.equal(helpers.normalizeChannels(samplePayload().channels).channels.length, 4);
  assert.match(helpers.normalizeChannels(samplePayload().channels.slice(0, 3)).error, /exactly 4/);
});

test('POST pertama menyimpan dan mengembalikan ACK stored', async () => {
  process.env.WEBHOOK_SECRET = 'test-secret';
  process.env.DB_HOST = 'test';
  process.env.DB_USER = 'test';
  process.env.DB_PASSWORD = 'test';
  process.env.DB_NAME = 'test';
  database.clear();

  const res = makeResponse();
  await handler(makeRequest(samplePayload()), res);
  assert.equal(res.statusCode, 200);
  assert.equal(res.body.success, true);
  assert.equal(res.body.ack, true);
  assert.equal(res.body.saved, true);
  assert.equal(res.body.ack_status, 'stored');
});

test('pengiriman ulang dengan ID dan isi sama mendapat ACK duplicate', async () => {
  const res = makeResponse();
  await handler(makeRequest(samplePayload()), res);
  assert.equal(res.statusCode, 200);
  assert.equal(res.body.success, true);
  assert.equal(res.body.ack, true);
  assert.equal(res.body.saved, false);
  assert.equal(res.body.duplicate, true);
  assert.equal(res.body.ack_status, 'already_stored');
});

test('ID sama dengan isi berbeda ditolak agar collision tidak dianggap sukses', async () => {
  const altered = samplePayload();
  altered.channels[0].voltage_mV += 1;
  const res = makeResponse();
  await handler(makeRequest(altered), res);
  assert.equal(res.statusCode, 409);
  assert.equal(res.body.ack, false);
  assert.equal(res.body.error_code, 'MESSAGE_ID_CONFLICT');
});

test('request tanpa token ditolak', async () => {
  const res = makeResponse();
  await handler(makeRequest(samplePayload(), ''), res);
  assert.equal(res.statusCode, 401);
});

test('timestamp tidak tersedia ditolak', async () => {
  const payload = samplePayload();
  delete payload.timestamp;
  const res = makeResponse();
  await handler(makeRequest(payload), res);
  assert.equal(res.statusCode, 400);
});
