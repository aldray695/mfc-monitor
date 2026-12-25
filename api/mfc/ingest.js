const mysql = require("mysql2/promise");
const crypto = require("crypto");
const https = require("https");


// =====================================================
// SHARED CONNECTIONS (Vercel warm instances)
// =====================================================
// Reuse a small TiDB pool instead of opening a new TLS/TCP connection
// for every MQTT message. Each warm Vercel instance owns its own pool.
let tidbPool;

function getTidbPool() {
  if (!tidbPool) {
    const required = [
      "DB_HOST",
      "DB_USER",
      "DB_PASSWORD",
      "DB_NAME",
    ];

    const missing = required.filter((key) => !process.env[key]);
    if (missing.length > 0) {
      throw new Error(`Missing TiDB environment variables: ${missing.join(", ")}`);
    }

    const requestedPoolLimit = Number.parseInt(process.env.DB_POOL_LIMIT || "5", 10);
    const poolLimit = Number.isFinite(requestedPoolLimit)
      ? Math.min(10, Math.max(1, requestedPoolLimit))
      : 5;

    tidbPool = mysql.createPool({
      host: process.env.DB_HOST,
      port: Number(process.env.DB_PORT || 4000),
      user: process.env.DB_USER,
      password: process.env.DB_PASSWORD,
      database: process.env.DB_NAME,
      ssl: {
        rejectUnauthorized: true,
      },

      waitForConnections: true,
      // Supports a 3-5 message in-flight window without creating a new
      // TCP/TLS connection for every record. Can be tuned in Vercel env.
      connectionLimit: poolLimit,
      maxIdle: Math.min(5, poolLimit),
      idleTimeout: 15000,
      queueLimit: 50,
      connectTimeout: 10000,
      enableKeepAlive: true,
      keepAliveInitialDelay: 0,
    });
  }

  return tidbPool;
}

// Reuse HTTPS/TLS connections when publishing ACKs to EMQX.
const emqxHttpsAgent = new https.Agent({
  keepAlive: true,
  // Multiple ACKs in a batch can share TLS connections.
  maxSockets: 10,
  maxFreeSockets: 5,
  timeout: 15000,
});

// =====================================================
// 1. KONVERSI TIMESTAMP KE DATETIME WIB
// =====================================================
function toWIBDateTime(timestamp) {
  let date;

  if (
    timestamp === undefined ||
    timestamp === null ||
    timestamp === ""
  ) {
    date = new Date();
  } else if (
    typeof timestamp === "number" ||
    !Number.isNaN(Number(timestamp))
  ) {
    const ts = Number(timestamp);
    date = new Date(
      ts < 1000000000000 ? ts * 1000 : ts
    );
  } else {
    let timeString = String(timestamp).trim();

    // Timestamp tanpa zona waktu dianggap WIB.
    if (
      !timeString.endsWith("Z") &&
      !/[+-]\d{2}:?\d{2}$/.test(timeString)
    ) {
      timeString += "+07:00";
    }

    date = new Date(timeString);
  }

  if (Number.isNaN(date.getTime())) {
    throw new Error("Invalid timestamp");
  }

  const parts = new Intl.DateTimeFormat("en-GB", {
    timeZone: "Asia/Jakarta",
    year: "numeric",
    month: "2-digit",
    day: "2-digit",
    hour: "2-digit",
    minute: "2-digit",
    second: "2-digit",
    hourCycle: "h23",
  }).formatToParts(date);

  const values = {};

  for (const part of parts) {
    values[part.type] = part.value;
  }

  return (
    `${values.year}-${values.month}-${values.day} ` +
    `${values.hour}:${values.minute}:${values.second}`
  );
}

// =====================================================
// 2. MEMBACA NILAI DARI BEBERAPA NAMA FIELD
// =====================================================
function getFirstValue(item, fields) {
  for (const field of fields) {
    if (
      item[field] !== undefined &&
      item[field] !== null &&
      item[field] !== ""
    ) {
      return item[field];
    }
  }

  return null;
}
// =====================================================
// 3. VALIDASI ID DAN 4 CHANNEL
// =====================================================
function resolveMessageId(data, measuredAt, channels, deviceId) {
  const recordId = String(data.record_id || "").trim();

  if (!recordId || recordId.length > 64 || !/^[A-Za-z0-9_-]+$/.test(recordId)) {
    return { error: "Invalid or missing record_id" };
  }

  return {
    messageId: recordId,
    idSource: "device"
  };
}

function normalizeChannels(channels) {
  if (!Array.isArray(channels) || channels.length !== 4) {
    return { error: "Payload must contain exactly 4 channels" };
  }

  const result = new Map();

  for (const item of channels) {
    if (!item || typeof item !== "object") {
      return { error: "Invalid channel object" };
    }

    const channel = Number(item.channel);

    if (!Number.isInteger(channel) || channel < 1 || channel > 4) {
      return { error: "Invalid channel number" };
    }

    if (result.has(channel)) {
      return { error: "Duplicate channel" };
    }

    const voltage = Number(item.voltage_mV ?? item.voltage_mv ?? item.voltage);
    const rawCurrent = item.current_mA ?? item.current_ma ?? item.current;
    const current = rawCurrent == null ? null : Number(rawCurrent);

    if (!Number.isFinite(voltage)) {
      return { error: "Invalid voltage" };
    }

    if (current !== null && !Number.isFinite(current)) {
      return { error: "Invalid current" };
    }

    result.set(channel, { voltage, current });
  }

  for (let channel = 1; channel <= 4; channel++) {
    if (!result.has(channel)) {
      return { error: `Missing channel ${channel}` };
    }
  }

  return {
    channels: [1, 2, 3, 4].map(channel => result.get(channel))
  };
}

// =====================================================
// 2B. MENGIRIM ACK KEMBALI KE ESP32 MELALUI EMQX
// =====================================================
function publishEmqxAck({ deviceId, recordId, ackStatus }) {
  const apiBase = String(process.env.EMQX_API_URL || "").trim().replace(/\/+$/, "");
  const appId = String(process.env.EMQX_APP_ID || "").trim();
  const appSecret = String(process.env.EMQX_APP_SECRET || "");
  const topicPrefix = String(
    process.env.EMQX_ACK_TOPIC_PREFIX || "mfc/ack"
  ).trim().replace(/^\/+|\/+$/g, "");

  if (!apiBase || !appId || !appSecret || !topicPrefix) {
    throw new Error("EMQX ACK environment variables are incomplete");
  }

  const publishUrl = new URL(`${apiBase}/publish`);
  if (publishUrl.protocol !== "https:") {
    throw new Error("EMQX_API_URL must use HTTPS");
  }

  const topic = `${topicPrefix}/${deviceId}`;
  const ackMessage = {
    ack: true,
    success: true,
    device_id: deviceId,
    record_id: recordId,
    ack_status: ackStatus,
  };

  const requestBody = Buffer.from(JSON.stringify({
    topic,
    qos: 1,
    retain: false,
    payload_encoding: "plain",
    payload: JSON.stringify(ackMessage),
  }));

  const authorization = Buffer.from(`${appId}:${appSecret}`).toString("base64");

  return new Promise((resolve, reject) => {
    const request = https.request(
      publishUrl,
      {
        method: "POST",
        headers: {
          Authorization: `Basic ${authorization}`,
          "Content-Type": "application/json",
          "Content-Length": requestBody.length,
        },
        agent: emqxHttpsAgent,
        timeout: 7000,
      },
      (response) => {
        const chunks = [];

        response.on("data", (chunk) => chunks.push(Buffer.from(chunk)));
        response.on("end", () => {
          const responseBody = Buffer.concat(chunks).toString("utf8");
          const statusCode = response.statusCode || 0;

          // EMQX documents 200 as delivered to a subscriber.
          // 202 means there was no matching subscriber, so do not
          // report the transaction as fully acknowledged to the ESP32.
          if (statusCode !== 200) {
            reject(new Error(
              `EMQX publish failed (HTTP ${statusCode}): ${responseBody.slice(0, 300)}`
            ));
            return;
          }

          resolve({ topic, statusCode, responseBody });
        });
      }
    );

    request.on("error", reject);
    request.on("timeout", () => {
      request.destroy(new Error("EMQX publish request timed out"));
    });

    request.write(requestBody);
    request.end();
  });
}



// =====================================================
// 2C. VALIDASI DAN PROSES BATCH 1-10 RECORD
// =====================================================
const MAX_BATCH_RECORDS = 10;

function prepareBatchRecord(item, index) {
  if (!item || typeof item !== "object" || Array.isArray(item)) {
    return { error: `Record ${index + 1} must be a JSON object` };
  }

  if (!Array.isArray(item.channels) || item.channels.length !== 4) {
    return { error: `Record ${index + 1} must contain exactly 4 channels` };
  }

  const normalized = normalizeChannels(item.channels);
  if (normalized.error) {
    return { error: `Record ${index + 1}: ${normalized.error}` };
  }

  if (item.timestamp === undefined || item.timestamp === null || item.timestamp === "") {
    return { error: `Record ${index + 1}: timestamp is required` };
  }

  let measuredAt;
  try {
    measuredAt = toWIBDateTime(item.timestamp);
  } catch (error) {
    return { error: `Record ${index + 1}: ${error.message}` };
  }

  const messageId = String(item.record_id || "").trim();
  if (!messageId || messageId.length > 64 || !/^[A-Za-z0-9_-]+$/.test(messageId)) {
    return { error: `Record ${index + 1}: invalid or missing record_id` };
  }

  const deviceId = String(item.device_id || "MFC-DAQ-001").trim();
  if (!/^[A-Za-z0-9_-]{1,48}$/.test(deviceId)) {
    return { error: `Record ${index + 1}: invalid device_id` };
  }

  const [ch1, ch2, ch3, ch4] = normalized.channels;
  return {
    data: item,
    messageId,
    deviceId,
    measuredAt,
    channels: normalized.channels,
    ch1, ch2, ch3, ch4,
  };
}

function compareStoredRecord(existing, record) {
  const fields = [
    ["ch1_voltage_mv", record.ch1.voltage, 0.01],
    ["ch1_current_ma", record.ch1.current, 0.001],
    ["ch2_voltage_mv", record.ch2.voltage, 0.01],
    ["ch2_current_ma", record.ch2.current, 0.001],
    ["ch3_voltage_mv", record.ch3.voltage, 0.01],
    ["ch3_current_ma", record.ch3.current, 0.001],
    ["ch4_voltage_mv", record.ch4.voltage, 0.01],
    ["ch4_current_ma", record.ch4.current, 0.001],
  ];

  if (existing.measured_at_text !== record.measuredAt) {
    return { compatible: false, needsUpdate: false };
  }

  let needsUpdate = false;
  for (const [column, incoming, tolerance] of fields) {
    const stored = existing[column];

    // Nilai lama yang NULL boleh dilengkapi, tetapi nilai terisi tidak ditimpa.
    if (stored === null || stored === undefined) {
      if (incoming !== null && incoming !== undefined) needsUpdate = true;
      continue;
    }

    // Payload tanpa nilai tidak boleh menghapus nilai yang sudah tersimpan.
    if (incoming === null || incoming === undefined) continue;

    if (Math.abs(Number(stored) - Number(incoming)) > tolerance) {
      return { compatible: false, needsUpdate: false };
    }
  }
  return { compatible: true, needsUpdate };
}

function sameStoredRecord(existing, record) {
  return compareStoredRecord(existing, record).compatible;
}

async function fillMissingStoredValues(connection, record) {
  const columns = [
    "ch1_voltage_mv", "ch1_current_ma",
    "ch2_voltage_mv", "ch2_current_ma",
    "ch3_voltage_mv", "ch3_current_ma",
    "ch4_voltage_mv", "ch4_current_ma",
  ];
  const values = [
    record.ch1.voltage, record.ch1.current,
    record.ch2.voltage, record.ch2.current,
    record.ch3.voltage, record.ch3.current,
    record.ch4.voltage, record.ch4.current,
    record.messageId,
  ];
  const assignments = columns.map((column) =>
    `${column} = COALESCE(${column}, ?)`
  ).join(", ");

  await connection.execute(
    `UPDATE mfc_history SET ${assignments} WHERE message_id = ?`,
    values
  );
}


async function handleBatchRecords(rawRecords, requestStartedAt) {
  if (!Array.isArray(rawRecords) || rawRecords.length < 1 || rawRecords.length > MAX_BATCH_RECORDS) {
    return {
      statusCode: 400,
      body: {
        success: false,
        ack: false,
        message: `Batch must contain between 1 and ${MAX_BATCH_RECORDS} records`,
        max_batch_records: MAX_BATCH_RECORDS,
      },
    };
  }

  const records = [];
  const seenIds = new Set();
  for (let i = 0; i < rawRecords.length; i++) {
    const prepared = prepareBatchRecord(rawRecords[i], i);
    if (prepared.error) {
      return {
        statusCode: 400,
        body: { success: false, ack: false, message: prepared.error },
      };
    }
    if (seenIds.has(prepared.messageId)) {
      return {
        statusCode: 400,
        body: {
          success: false,
          ack: false,
          message: "Duplicate record_id inside the same batch",
          record_id: prepared.messageId,
        },
      };
    }
    seenIds.add(prepared.messageId);
    records.push(prepared);
  }

  let connection;
  const dbStartedAt = Date.now();
  const results = records.map((record) => ({
    record_id: record.messageId,
    device_id: record.deviceId,
    status: "pending",
  }));

  try {
    const acquireStartedAt = Date.now();
    connection = await getTidbPool().getConnection();
    const acquireMs = Date.now() - acquireStartedAt;

    const sessionStartedAt = Date.now();
    await connection.query("SET time_zone = '+07:00'");
    const sessionMs = Date.now() - sessionStartedAt;

    const ids = records.map((record) => record.messageId);
    const idPlaceholders = ids.map(() => "?").join(", ");

    // First read identifies already-stored IDs and catches conflicts before insert.
    const selectExistingStartedAt = Date.now();
    const [existingRows] = await connection.execute(
      `SELECT
        message_id,
        CAST(measured_at AS CHAR) AS measured_at_text,
        ch1_voltage_mv, ch1_current_ma,
        ch2_voltage_mv, ch2_current_ma,
        ch3_voltage_mv, ch3_current_ma,
        ch4_voltage_mv, ch4_current_ma
      FROM mfc_history
      WHERE message_id IN (${idPlaceholders})`,
      ids
    );
    const selectExistingMs = Date.now() - selectExistingStartedAt;

    const existingById = new Map(existingRows.map((row) => [String(row.message_id), row]));
    const newRecords = [];
    const conflicts = [];

    for (let i = 0; i < records.length; i++) {
      const record = records[i];
      const existing = existingById.get(record.messageId);

      if (existing) {
        const comparison = compareStoredRecord(existing, record);
        if (comparison.compatible) {
          if (comparison.needsUpdate) {
            await fillMissingStoredValues(connection, record);
            results[i].status = "updated_missing_fields";
          } else {
            results[i].status = "already_stored";
          }
        } else {
          results[i].status = "conflict";
          conflicts.push({ record_id: record.messageId, device_id: record.deviceId });
        }
      } else {
        newRecords.push(record);
      }
    }

    let insertAffectedRows = 0;
    let insertMs = 0;

    if (newRecords.length > 0) {
      const rowSql = "(?, ?, ?, ?, ?, ?, ?, ?, ?, ?, 'valid')";
      const valuesSql = newRecords.map(() => rowSql).join(", ");
      const insertValues = [];

      for (const record of newRecords) {
        insertValues.push(
          record.messageId,
          record.measuredAt,
          record.ch1.voltage, record.ch1.current,
          record.ch2.voltage, record.ch2.current,
          record.ch3.voltage, record.ch3.current,
          record.ch4.voltage, record.ch4.current
        );
      }

      const insertStartedAt = Date.now();
      // INSERT IGNORE handles a simultaneous retry/race on UNIQUE(message_id).
      // A follow-up SELECT verifies the final stored values before any ACK is sent.
      const [insertResult] = await connection.execute(
        `INSERT IGNORE INTO mfc_history (
          message_id, measured_at,
          ch1_voltage_mv, ch1_current_ma,
          ch2_voltage_mv, ch2_current_ma,
          ch3_voltage_mv, ch3_current_ma,
          ch4_voltage_mv, ch4_current_ma,
          status
        ) VALUES ${valuesSql}`,
        insertValues
      );
      insertAffectedRows = Number(insertResult.affectedRows || 0);
      insertMs = Date.now() - insertStartedAt;

      const verifyStartedAt = Date.now();
      const newIds = newRecords.map((record) => record.messageId);
      const newPlaceholders = newIds.map(() => "?").join(", ");
      const [verifiedRows] = await connection.execute(
        `SELECT
          message_id,
          CAST(measured_at AS CHAR) AS measured_at_text,
          ch1_voltage_mv, ch1_current_ma,
          ch2_voltage_mv, ch2_current_ma,
          ch3_voltage_mv, ch3_current_ma,
          ch4_voltage_mv, ch4_current_ma
        FROM mfc_history
        WHERE message_id IN (${newPlaceholders})`,
        newIds
      );
      const verifiedById = new Map(verifiedRows.map((row) => [String(row.message_id), row]));

      for (const record of newRecords) {
        const existing = verifiedById.get(record.messageId);
        const index = records.findIndex((item) => item.messageId === record.messageId);
        if (!existing) {
          results[index].status = "not_stored";
          conflicts.push({ record_id: record.messageId, device_id: record.deviceId, reason: "record_not_found_after_insert" });
          continue;
        }
        const comparison = compareStoredRecord(existing, record);
        if (!comparison.compatible) {
          results[index].status = "conflict";
          conflicts.push({ record_id: record.messageId, device_id: record.deviceId });
          continue;
        }
        if (comparison.needsUpdate) {
          await fillMissingStoredValues(connection, record);
          results[index].status = "updated_missing_fields";
        } else {
          results[index].status = existingById.has(record.messageId)
            ? "already_stored"
            : "stored";
        }
      }

      var verifyMs = Date.now() - verifyStartedAt;
    } else {
      var verifyMs = 0;
    }

    console.log("MFC BATCH DB COMPLETE:", {
      batch_count: records.length,
      inserted_count: insertAffectedRows,
      existing_count: existingRows.length,
      conflict_count: conflicts.length,
      acquire_ms: acquireMs,
      session_setup_ms: sessionMs,
      initial_select_ms: selectExistingMs,
      insert_ms: insertMs,
      verify_ms: verifyMs,
      db_total_ms: Date.now() - dbStartedAt,
    });
  } finally {
    if (connection) {
      connection.release();
      connection = null;
    }
  }

  const validForAck = records.filter((record) => {
    const result = results.find((item) => item.record_id === record.messageId);
    return result && (
      result.status === "stored" ||
      result.status === "already_stored" ||
      result.status === "updated_missing_fields"
    );
  });

  // Publish per-record ACKs concurrently. Each ACK retains its own record_id;
  // ESP32 can acknowledge records independently and advance its checkpoint safely.
  const ackStartedAt = Date.now();
  const ackOutcomes = await Promise.allSettled(
    validForAck.map((record) => publishEmqxAck({
      deviceId: record.deviceId,
      recordId: record.messageId,
      ackStatus: results.find((item) => item.record_id === record.messageId).status,
    }))
  );

  const ackFailures = [];
  let ackSuccessCount = 0;
  ackOutcomes.forEach((outcome, index) => {
    const record = validForAck[index];
    if (outcome.status === "fulfilled") {
      ackSuccessCount++;
      console.log("MFC BATCH ACK PUBLISHED:", {
        topic: outcome.value.topic,
        record_id: record.messageId,
        device_id: record.deviceId,
        emqx_http_status: outcome.value.statusCode,
      });
    } else {
      ackFailures.push({
        record_id: record.messageId,
        device_id: record.deviceId,
        message: outcome.reason?.message || "Unknown EMQX publish error",
      });
    }
  });

  const totalMs = Date.now() - requestStartedAt;
  console.log("MFC BATCH COMPLETE:", {
    batch_count: records.length,
    ack_success_count: ackSuccessCount,
    ack_failure_count: ackFailures.length,
    conflict_count: conflicts.length,
    ack_publish_ms: Date.now() - ackStartedAt,
    total_ms: totalMs,
  });

  if (ackFailures.length > 0) {
    return {
      statusCode: 502,
      body: {
        success: false,
        ack: false,
        batch: true,
        message: "Some MQTT ACK messages could not be published; retry the same batch",
        records: results,
        ack_failures: ackFailures,
        processing_duration_ms: totalMs,
      },
    };
  }

  if (conflicts.length > 0) {
    return {
      statusCode: 409,
      body: {
        success: false,
        ack: false,
        batch: true,
        message: "Some record_id values conflict with data already stored",
        records: results,
        conflicts,
        processing_duration_ms: totalMs,
      },
    };
  }

  return {
    statusCode: 200,
    body: {
      success: true,
      ack: true,
      batch: true,
      batch_count: records.length,
      ack_count: ackSuccessCount,
      records: results,
      processing_duration_ms: totalMs,
    },
  };
}


// =====================================================
// 3. API HANDLER
// =====================================================
module.exports = async function handler(req, res) {

  // Hanya menerima POST.
  if (req.method !== "POST") {
    return res.status(405).json({
      success: false,
      message: "Method not allowed",
    });
  }

  // ===================================================
  // 4. VALIDASI WEBHOOK SECRET
  // ===================================================
  const secret = process.env.WEBHOOK_SECRET;
  const token = req.headers.authorization;

  if (!secret || token !== `Bearer ${secret}`) {
    console.error("AUTHENTICATION FAILED");

    return res.status(401).json({
      success: false,
      message: "Unauthorized",
    });
  }

  let connection;
  const requestStartedAt = Date.now();

  try {

    // =================================================
    // 5. MEMBACA PAYLOAD
    // =================================================
    let data = req.body;

    if (typeof data === "string") {
      try {
        data = JSON.parse(data);
      } catch (error) {
        return res.status(400).json({
          success: false,
          message: "Invalid JSON payload",
        });
      }
    }

    // Backward-compatible input shapes:
    // 1) Existing single-record object: { device_id, record_id, timestamp, channels }
    // 2) Batch envelope: { records: [record1, ...] }
    // 3) Bare JSON array: [record1, record2, ...]
    const batchRecords = Array.isArray(data)
      ? data
      : (data && Array.isArray(data.records) ? data.records : null);

    if (batchRecords !== null) {
      const batchResult = await handleBatchRecords(batchRecords, requestStartedAt);
      return res.status(batchResult.statusCode).json(batchResult.body);
    }

    if (!data || typeof data !== "object" || Array.isArray(data)) {
      return res.status(400).json({
        success: false,
        message: "Invalid payload",
      });
    }

    // =================================================
    // 6. DIAGNOSTIK PAYLOAD
    // =================================================
    console.log("========== MFC PAYLOAD ==========");

    console.log({
      device: data.device,
      timestamp: data.timestamp,
      payloadKeys: Object.keys(data),
      channelsIsArray: Array.isArray(data.channels),
      channelsLength: data.channels?.length,
      channelFields: Array.isArray(data.channels)
        ? data.channels.map((item) => ({
            channel: item?.channel,
            fields:
              item && typeof item === "object"
                ? Object.keys(item)
                : [],
          }))
        : null,
    });

    console.log("=================================");

    // =================================================
    // 7. VALIDASI CHANNELS
    // =================================================
    if (!Array.isArray(data.channels)) {
      return res.status(400).json({
        success: false,
        message: "Payload must contain a channels array",
        received_keys: Object.keys(data),
      });
    }

    if (data.channels.length !== 4) {
      return res.status(400).json({
        success: false,
        message: "Payload must contain exactly 4 channels",
        received_channels: data.channels.length,
      });
    }

    // =================================================
    // 8. MEMPROSES DATA CH1 - CH4
    // =================================================
    const channelMap = new Map();

    for (const item of data.channels) {

      if (!item || typeof item !== "object") {
        return res.status(400).json({
          success: false,
          message: "Invalid channel object",
        });
      }

      const channel = Number(item.channel);

      // Menerima voltage atau voltage_mV.
      const voltageRaw = getFirstValue(item, [
        "voltage_mV",
        "voltage_mv",
        "voltage",
      ]);

      // Menerima current atau current_mA.
      const currentRaw = getFirstValue(item, [
        "current_mA",
        "current_ma",
        "current",
      ]);

      const voltage =
        voltageRaw === null
          ? NaN
          : Number(voltageRaw);

      const current =
        currentRaw === null
          ? null
          : Number(currentRaw);

      // Validasi nomor channel.
      if (
        !Number.isInteger(channel) ||
        channel < 1 ||
        channel > 4
      ) {
        console.error("INVALID CHANNEL:", item);

        return res.status(400).json({
          success: false,
          message: "Channel must be between 1 and 4",
          received_channel: item.channel,
        });
      }

      // Validasi tegangan.
      if (!Number.isFinite(voltage)) {
        console.error("INVALID VOLTAGE:", {
          channel,
          fields: Object.keys(item),
          value: voltageRaw,
        });

        return res.status(400).json({
          success: false,
          message: "Invalid voltage value",
          channel,
          received_voltage: voltageRaw,
          available_fields: Object.keys(item),
        });
      }

      // Validasi arus jika tersedia.
      if (
        current !== null &&
        !Number.isFinite(current)
      ) {
        console.error("INVALID CURRENT:", {
          channel,
          value: currentRaw,
        });

        return res.status(400).json({
          success: false,
          message: "Invalid current value",
          channel,
          received_current: currentRaw,
        });
      }

      // Cegah channel duplikat.
      if (channelMap.has(channel)) {
        return res.status(400).json({
          success: false,
          message: "Duplicate channel",
          channel,
        });
      }

      channelMap.set(channel, {
        voltage,
        current,
      });
    }

    // =================================================
    // 9. MEMASTIKAN SEMUA CHANNEL TERSEDIA
    // =================================================
    for (let channel = 1; channel <= 4; channel++) {
      if (!channelMap.has(channel)) {
        return res.status(400).json({
          success: false,
          message: `Missing channel ${channel}`,
        });
      }
    }

    const ch1 = channelMap.get(1);
    const ch2 = channelMap.get(2);
    const ch3 = channelMap.get(3);
    const ch4 = channelMap.get(4);

  // =================================================
// 10. VALIDASI TIMESTAMP
// =================================================
if (
  data.timestamp === undefined ||
  data.timestamp === null ||
  data.timestamp === ""
) {
  return res.status(400).json({
    success: false,
    message: "Timestamp is required",
    error_code: "MISSING_TIMESTAMP",
  });
}

let measuredAt;

try {
  measuredAt = toWIBDateTime(data.timestamp);
} catch (error) {
  return res.status(400).json({
    success: false,
    message: "Invalid timestamp",
    error: error.message,
    error_code: "INVALID_TIMESTAMP",
  });
}
// =================================================
// 10B. VALIDASI RECORD ID DARI ESP32
// =================================================
const recordId = String(data.record_id || "").trim();

if (
  !recordId ||
  recordId.length > 64 ||
  !/^[A-Za-z0-9_-]+$/.test(recordId)
) {
  return res.status(400).json({
    success: false,
    message: "Invalid or missing record_id",
    error_code: "INVALID_RECORD_ID",
    received_record_id: data.record_id || null,
  });
}

// Gunakan ID asli dari perangkat. Device ID dipakai untuk topic ACK.
const messageId = recordId;
const deviceId = String(data.device_id || "MFC-DAQ-001").trim();

if (!/^[A-Za-z0-9_-]{1,48}$/.test(deviceId)) {
  return res.status(400).json({
    success: false,
    ack: false,
    message: "Invalid device_id",
    error_code: "INVALID_DEVICE_ID",
  });
}

console.log("MFC RECORD CHECK:", {
  record_id: messageId,
  device: data.device,
  device_id: data.device_id,
  timestamp: data.timestamp,
  measuredAt: measuredAt,
  measurement_epoch: data.measurement_epoch,
  channels: {
    CH1: ch1,
    CH2: ch2,
    CH3: ch3,
    CH4: ch4
  }
});
    // =================================================
    // 11. AMBIL KONEKSI DARI POOL TIDB
    // =================================================
    const dbAcquireStartedAt = Date.now();
    connection = await getTidbPool().getConnection();

    console.log("TIDB POOL CONNECTION ACQUIRED:", {
      duration_ms: Date.now() - dbAcquireStartedAt,
    });

    // Atur zona waktu pada sesi yang dipinjam. Koneksi akan dikembalikan
    // ke pool setelah transaksi DB selesai, bukan ditutup setiap request.
    const dbSessionStartedAt = Date.now();
    await connection.query("SET time_zone = '+07:00'");

    console.log("TIDB SESSION READY:", {
      duration_ms: Date.now() - dbSessionStartedAt,
    });

// =================================================
// 12. INSERT KE MFC_HISTORY
// =================================================

const values = [
  messageId,
  measuredAt,

  ch1.voltage,
  ch1.current,

  ch2.voltage,
  ch2.current,

  ch3.voltage,
  ch3.current,

  ch4.voltage,
  ch4.current,
];

let saved = false;
let duplicate = false;
const dbOperationStartedAt = Date.now();

try {
  const [result] = await connection.execute(
    `INSERT INTO mfc_history (
      message_id,
      measured_at,
      ch1_voltage_mv,
      ch1_current_ma,
      ch2_voltage_mv,
      ch2_current_ma,
      ch3_voltage_mv,
      ch3_current_ma,
      ch4_voltage_mv,
      ch4_current_ma,
      status
    ) VALUES (
      ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, 'valid'
    )`,
    values
  );

  saved = result.affectedRows === 1;

} catch (error) {

  // Hanya tangani error duplicate key.
  if (
    error.code !== "ER_DUP_ENTRY" &&
    error.errno !== 1062
  ) {
    throw error;
  }

  // Ambil data lama dengan ID yang sama.
  const [rows] = await connection.execute(
    `SELECT
      CAST(measured_at AS CHAR) AS measured_at_text,
      ch1_voltage_mv,
      ch1_current_ma,
      ch2_voltage_mv,
      ch2_current_ma,
      ch3_voltage_mv,
      ch3_current_ma,
      ch4_voltage_mv,
      ch4_current_ma
    FROM mfc_history
    WHERE message_id = ?
    LIMIT 1`,
    [messageId]
  );

  if (rows.length === 0) {
    throw new Error(
      "Duplicate ID detected but existing record was not found"
    );
  }

  const existing = rows[0];

  // [PATCH] Toleransi kecil: data replay dari SD card dibaca ulang dari CSV
  // (6 desimal) sehingga bisa berbeda sangat kecil dari data live.
  // Tegangan (mV) memakai toleransi 0.01, arus (mA) 0.001.
  const comparison = compareStoredRecord(existing, {
    measuredAt,
    ch1, ch2, ch3, ch4
  });

 if (!comparison.compatible) {
  console.error("MFC RECORD ID CONFLICT:", {
    messageId,
    incoming: {
      measuredAt,
      CH1: ch1,
      CH2: ch2,
      CH3: ch3,
      CH4: ch4
    },
    existing: {
      measuredAt: existing.measured_at_text,
      CH1: {
        voltage: existing.ch1_voltage_mv,
        current: existing.ch1_current_ma
      },
      CH2: {
        voltage: existing.ch2_voltage_mv,
        current: existing.ch2_current_ma
      },
      CH3: {
        voltage: existing.ch3_voltage_mv,
        current: existing.ch3_current_ma
      },
      CH4: {
        voltage: existing.ch4_voltage_mv,
        current: existing.ch4_current_ma
      }
    }
  });

  return res.status(409).json({
    success: false,
    ack: false,
    error_code: "MESSAGE_ID_CONFLICT",
    message: "Record ID exists with different data",
    message_id: messageId,
  });
}

  if (comparison.needsUpdate) {
    await fillMissingStoredValues(connection, {
      messageId,
      ch1, ch2, ch3, ch4
    });
    console.log("MFC EXISTING RECORD ENRICHED:", {
      record_id: messageId,
      updated_missing_fields: true
    });
  }

  duplicate = true;
}

console.log("TIDB WRITE COMPLETE:", {
  record_id: messageId,
  saved,
  duplicate,
  duration_ms: Date.now() - dbOperationStartedAt,
});

// Data sudah committed (autocommit). Kembalikan koneksi pool sebelum
// menunggu panggilan HTTPS ke EMQX agar tidak menahan slot database.
if (connection) {
  connection.release();
  connection = null;
}

// =================================================
// 13. TERBITKAN MQTT ACK SETELAH DATA AMAN DI TIDB
// =================================================

console.log("MFC HISTORY RESULT:", {
  messageId,
  measuredAt,
  saved,
  duplicate,
});

// ACK juga dikirim untuk duplicate yang sudah diverifikasi identik.
// Konflik record_id sudah return 409 di atas, jadi tidak pernah mendapat ACK sukses.
const ackStatus = duplicate ? "already_stored" : "stored";
const ackPublishStartedAt = Date.now();

try {
  const ackPublish = await publishEmqxAck({
    deviceId,
    recordId: messageId,
    ackStatus,
  });

  console.log("MFC MQTT ACK PUBLISHED:", {
    topic: ackPublish.topic,
    device_id: deviceId,
    record_id: messageId,
    ack_status: ackStatus,
    emqx_http_status: ackPublish.statusCode,
    duration_ms: Date.now() - ackPublishStartedAt,
  });
} catch (ackError) {
  console.error("MFC MQTT ACK PUBLISH FAILED:", {
    device_id: deviceId,
    record_id: messageId,
    message: ackError.message,
  });

  // Data mungkin sudah tersimpan di TiDB. ESP32 akan mengirim ulang record
  // yang sama; jalur duplicate di atas akan memeriksa data lalu mencoba ACK lagi.
  return res.status(502).json({
    success: false,
    ack: false,
    saved,
    duplicate,
    device_id: deviceId,
    record_id: messageId,
    message: "Data processed but MQTT ACK could not be delivered",
    error_code: "EMQX_ACK_PUBLISH_FAILED",
  });
}

// Jika data sudah pernah tersimpan dan isinya sama.
if (duplicate) {
  const processingDuration = Date.now() - requestStartedAt;
  console.log("MFC REQUEST COMPLETE:", {
    record_id: messageId,
    duplicate: true,
    processing_duration_ms: processingDuration,
  });

  return res.status(200).json({
    success: true,
    ack: true,
    saved: false,
    duplicate: true,
    ack_status: "already_stored",
    device: data.device || null,
    device_id: deviceId,
    record_id: messageId,
    message_id: messageId,
    measured_at: measuredAt,
    message: "Duplicate data already stored",
    processing_duration_ms: processingDuration,
  });
}

// Jika data baru berhasil disimpan.
const processingDuration = Date.now() - requestStartedAt;
console.log("MFC REQUEST COMPLETE:", {
  record_id: messageId,
  duplicate: false,
  processing_duration_ms: processingDuration,
});

return res.status(200).json({
  success: true,
  ack: true,
  saved: true,
  duplicate: false,
  ack_status: "stored",
  device: data.device || null,
  device_id: deviceId,
  record_id: messageId,
  message_id: messageId,
  measured_at: measuredAt,

  channels: {
    CH1: ch1,
    CH2: ch2,
    CH3: ch3,
    CH4: ch4,
  },
  processing_duration_ms: processingDuration,
});


  } catch (error) {

    // =================================================
    // 14. ERROR HANDLING
    // =================================================
    console.error("MFC INGEST ERROR:", {
      message: error.message,
      code: error.code,
      processing_duration_ms: requestStartedAt
        ? Date.now() - requestStartedAt
        : null,
      stack: error.stack,
    });

    return res.status(500).json({
      success: false,
      message: "Failed to save data",
      error: error.message,
      error_code: error.code || null,
    });

  } finally {

    // =================================================
    // 15. MENGEMBALIKAN KONEKSI KE POOL
    // =================================================
    if (connection) {
      try {
        connection.release();
      } catch (releaseError) {
        console.error(
          "DATABASE RELEASE ERROR:",
          releaseError.message
        );
      }
    }
  }
}


// =====================================================
// EXPORT HELPER UNTUK UNIT TEST
// =====================================================
module.exports._helpers = {
  toWIBDateTime,
  resolveMessageId,
  normalizeChannels,
  prepareBatchRecord,
  sameStoredRecord,
  compareStoredRecord,
  MAX_BATCH_RECORDS
};
