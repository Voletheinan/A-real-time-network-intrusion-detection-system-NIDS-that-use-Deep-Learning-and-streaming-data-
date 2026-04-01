const crypto = require('crypto');
const mongoose = require('mongoose');

const ATTACKS_COLLECTION = process.env.NIDS_ATTACKS_COLLECTION || 'detected_attacks';
const PREDICTIONS_COLLECTION = process.env.NIDS_PREDICTIONS_COLLECTION || 'predictions';
const DASHBOARD_REVIEWER = process.env.NIDS_DASHBOARD_REVIEWER || 'dashboard-admin';
const DASHBOARD_ALIAS_SALT = process.env.NIDS_DASHBOARD_ALIAS_SALT || 'nids-suspected-attacks';
const CONNECTION_TIMEOUT_MS = Number(process.env.NIDS_DASHBOARD_MONGO_TIMEOUT_MS || 2000);
const DEFAULT_MONGO_URIS = [
    process.env.NIDS_MONGODB_URI,
    process.env.MONGODB_URI,
    'mongodb://admin:password@mongodb:27017/nids?authSource=admin',
    'mongodb://admin:password@localhost:27018/nids?authSource=admin',
].filter(Boolean);
const UNIQUE_MONGO_URIS = [...new Set(DEFAULT_MONGO_URIS)];
const SUSPICIOUS_PORTS = new Set([22, 23, 445, 3389]);

const freeFormSchema = new mongoose.Schema({}, {
    strict: false,
    versionKey: false,
});

let activeConnection = null;
let activeConnectionPromise = null;

function safeNumber(value, fallback = 0) {
    const num = Number(value);
    return Number.isFinite(num) ? num : fallback;
}

function safeInt(value, fallback = null) {
    const num = Number(value);
    if (!Number.isFinite(num)) return fallback;
    return Math.trunc(num);
}

function normalizeLabel(rawValue) {
    const normalized = String(rawValue || '').trim().toLowerCase();
    if (normalized === 'attack') return 'malicious';
    if (normalized === 'normal') return 'benign';
    return normalized;
}

function titleize(rawValue) {
    return String(rawValue || '')
        .replace(/[_-]+/g, ' ')
        .split(' ')
        .filter(Boolean)
        .map((part) => part.charAt(0).toUpperCase() + part.slice(1))
        .join(' ');
}

function buildAlias(rawValue, prefix) {
    if (rawValue === undefined || rawValue === null || String(rawValue).trim() === '') {
        return `${prefix}-UNK`;
    }

    const digest = crypto
        .createHash('sha1')
        .update(`${DASHBOARD_ALIAS_SALT}:${prefix}:${String(rawValue).trim()}`)
        .digest('hex');
    const aliasNumber = Number.parseInt(digest.slice(0, 8), 16) % 1000;
    return `${prefix}-${String(aliasNumber).padStart(3, '0')}`;
}

function mapProtocolName(rawValue) {
    if (typeof rawValue === 'string' && rawValue.trim()) {
        const normalized = rawValue.trim().toUpperCase();
        if (['TCP', 'UDP', 'ICMP'].includes(normalized)) {
            return normalized;
        }
    }

    const protocolNumber = safeInt(rawValue);
    const protocolMap = {
        1: 'ICMP',
        6: 'TCP',
        17: 'UDP',
    };
    return protocolMap[protocolNumber] || 'Unknown';
}

function mapServiceName(destPort, protocolValue) {
    const port = safeInt(destPort);
    if (port === null) return 'Unknown Service';

    const serviceMap = {
        20: 'FTP-Data',
        21: 'FTP',
        22: 'SSH',
        23: 'Telnet',
        25: 'SMTP',
        53: 'DNS',
        80: 'HTTP',
        110: 'POP3',
        123: 'NTP',
        143: 'IMAP',
        161: 'SNMP',
        389: 'LDAP',
        443: 'HTTPS',
        445: 'SMB',
        465: 'SMTPS',
        587: 'Submission',
        993: 'IMAPS',
        995: 'POP3S',
        1433: 'MSSQL',
        1521: 'Oracle',
        3306: 'MySQL',
        3389: 'RDP',
        5432: 'PostgreSQL',
        6379: 'Redis',
        8080: 'HTTP-Alt',
        8443: 'HTTPS-Alt',
    };

    if (serviceMap[port]) {
        return serviceMap[port];
    }

    const protocolName = mapProtocolName(protocolValue);
    return protocolName !== 'Unknown' ? `${protocolName}/${port}` : `Port ${port}`;
}

function deriveRiskLevel(rawSeverity, attackScore) {
    const severity = String(rawSeverity || '').trim().toLowerCase();
    if (severity === 'high') return 'High';
    if (severity === 'medium') return 'Medium';
    if (severity === 'low') return 'Low';

    if (attackScore >= 0.95) return 'Critical';
    if (attackScore >= 0.9) return 'High';
    if (attackScore >= 0.75) return 'Medium';
    return 'Low';
}

function formatDateTime(rawValue) {
    if (!rawValue) return '--';

    const parsed = new Date(rawValue);
    if (Number.isNaN(parsed.getTime())) return String(rawValue);

    return parsed.toLocaleString('vi-VN', {
        hour12: false,
        year: 'numeric',
        month: '2-digit',
        day: '2-digit',
        hour: '2-digit',
        minute: '2-digit',
        second: '2-digit',
    });
}

function formatBytes(numValue) {
    const value = safeNumber(numValue, 0);
    if (value >= 1_000_000_000) return `${(value / 1_000_000_000).toFixed(1)} GB`;
    if (value >= 1_000_000) return `${(value / 1_000_000).toFixed(1)} MB`;
    if (value >= 1_000) return `${(value / 1_000).toFixed(1)} KB`;
    return `${Math.round(value)} B`;
}

function formatDuration(seconds) {
    const value = safeNumber(seconds, 0);
    if (value >= 1) return `${value.toFixed(2)} s`;
    return `${Math.round(value * 1000)} ms`;
}

function inferReasonCodes(features, attackScore) {
    const reasons = [];
    const destPort = safeInt(features.dest_port);
    const bytesIn = safeNumber(features.bytes_in);
    const packetsIn = safeNumber(features.num_pkts_in);
    const packetsOut = safeNumber(features.num_pkts_out);
    const entropy = safeNumber(features.entropy);
    const duration = safeNumber(features.duration);
    const totalPackets = packetsIn + packetsOut;

    if (SUSPICIOUS_PORTS.has(destPort)) reasons.push('suspicious_port');
    if (totalPackets >= 1000) reasons.push('high_packet_rate');
    if (bytesIn >= 100000) reasons.push('large_inbound_transfer');
    if (entropy > 0 && entropy <= 2.0) reasons.push('low_entropy_payload');
    if (duration > 0 && duration <= 0.1 && totalPackets >= 100) reasons.push('short_burst_duration');
    if (attackScore >= 0.9) reasons.push('elevated_attack_score');
    else if (attackScore >= 0.75) reasons.push('moderate_attack_score');

    return reasons.slice(0, 4);
}

function inferBehavior(predictedLabel, serviceName, reasonCodes) {
    const normalizedLabel = normalizeLabel(predictedLabel);
    const reasonSet = new Set(reasonCodes);
    const namedService = serviceName !== 'Unknown Service' ? serviceName : 'dịch vụ đích';

    if (reasonSet.has('high_packet_rate') && reasonSet.has('suspicious_port')) {
        return `Lưu lượng dồn dập tới ${namedService}`;
    }
    if (reasonSet.has('short_burst_duration') || reasonSet.has('high_packet_rate')) {
        return 'Bùng nổ gói tin trong thời gian ngắn';
    }
    if (reasonSet.has('large_inbound_transfer') && reasonSet.has('low_entropy_payload')) {
        return 'Khối lượng dữ liệu thấp entropy bất thường';
    }
    if (reasonSet.has('suspicious_port')) {
        return `Truy cập vào ${namedService} cần lưu ý`;
    }
    if (normalizedLabel === 'outlier') {
        return 'Mẫu lưu lượng lệch khỏi hành vi thông thường';
    }
    return 'Mô hình AI đánh dấu lưu lượng đáng ngờ';
}

function deriveAttackType(doc) {
    const candidates = [
        doc.ground_truth_label_name,
        doc.attack_type,
        doc.predicted_label,
        doc.class_name,
    ];

    for (const candidate of candidates) {
        const normalized = normalizeLabel(candidate);
        if (!normalized) continue;
        if (normalized === 'malicious') return 'Suspicious Traffic';
        if (normalized === 'outlier') return 'Outlier Pattern';
        if (normalized === 'benign') return 'Benign (reviewed)';
        return titleize(normalized);
    }

    return 'Unknown Pattern';
}

function formatReasonLabel(reasonCode) {
    return titleize(reasonCode);
}

function reviewStatusOf(doc) {
    const reviewStatus = String(doc.review_status || '').trim().toLowerCase();
    if (reviewStatus === 'confirmed' || reviewStatus === 'false_positive') {
        return reviewStatus;
    }
    return 'pending_review';
}

function reviewStatusLabel(reviewStatus) {
    if (reviewStatus === 'confirmed') return 'Đã xác nhận';
    if (reviewStatus === 'false_positive') return 'False positive';
    return 'Chờ xác nhận';
}

function featureHighlights(features) {
    return [
        { label: 'Bytes In', value: formatBytes(features.bytes_in) },
        { label: 'Packets In', value: String(Math.round(safeNumber(features.num_pkts_in))) },
        { label: 'Entropy', value: safeNumber(features.entropy).toFixed(2) },
        { label: 'Duration', value: formatDuration(features.duration) },
    ];
}

function buildRecordKey(doc) {
    if (doc.idempotency_key) return String(doc.idempotency_key);
    if (doc.flow_id) return `flow:${doc.flow_id}`;
    return `mongo:${String(doc._id)}`;
}

function buildSelector(recordKey) {
    if (!recordKey) {
        throw new Error('Missing record key');
    }
    if (recordKey.startsWith('flow:')) {
        return { flow_id: recordKey.slice(5) };
    }
    if (recordKey.startsWith('mongo:')) {
        const rawId = recordKey.slice(6);
        if (mongoose.Types.ObjectId.isValid(rawId)) {
            return { _id: new mongoose.Types.ObjectId(rawId) };
        }
        return { _id: rawId };
    }
    return { idempotency_key: recordKey };
}

function buildRecord(doc) {
    const features = doc.features && typeof doc.features === 'object' ? doc.features : {};
    const attackScore = safeNumber(doc.attack_score, safeNumber(doc.label_confidence, 0));
    const reasons = inferReasonCodes(features, attackScore);
    const service = mapServiceName(features.dest_port, features.proto);
    const reviewStatus = reviewStatusOf(doc);

    return {
        recordKey: buildRecordKey(doc),
        flowId: String(doc.flow_id || ''),
        timeLabel: formatDateTime(doc.event_time || doc.processed_at),
        eventTime: doc.event_time || doc.processed_at || null,
        riskScore: attackScore,
        riskPercent: `${Math.round(attackScore * 100)}%`,
        riskLevel: deriveRiskLevel(doc.severity, attackScore),
        attackType: deriveAttackType(doc),
        behavior: inferBehavior(doc.predicted_label, service, reasons),
        reasons: reasons.map(formatReasonLabel),
        featureHighlights: featureHighlights(features),
        sourceAlias: buildAlias(features.src_ip ?? doc.src_ip, 'SRC'),
        destinationAlias: buildAlias(features.dest_ip ?? doc.dest_ip, 'DST'),
        service,
        reviewStatus,
        reviewStatusLabel: reviewStatusLabel(reviewStatus),
        reviewedAt: doc.reviewed_at || null,
        reviewedAtLabel: doc.reviewed_at ? formatDateTime(doc.reviewed_at) : null,
        reviewedBy: doc.reviewed_by || null,
        canReview: Boolean(doc.idempotency_key || doc.flow_id || doc._id),
    };
}

async function ensureDashboardMongoConnection() {
    if (activeConnection?.readyState === 1) {
        return activeConnection;
    }
    if (activeConnectionPromise) {
        return activeConnectionPromise;
    }

    activeConnectionPromise = (async () => {
        let lastError = null;

        for (const uri of UNIQUE_MONGO_URIS) {
            const connection = mongoose.createConnection(uri, {
                serverSelectionTimeoutMS: CONNECTION_TIMEOUT_MS,
                maxPoolSize: 5,
            });

            try {
                await connection.asPromise();
                activeConnection = connection;
                return activeConnection;
            } catch (error) {
                lastError = error;
                await connection.destroy().catch(() => null);
            }
        }

        throw lastError || new Error('Unable to connect to MongoDB for suspected attacks');
    })();

    try {
        return await activeConnectionPromise;
    } finally {
        activeConnectionPromise = null;
    }
}

async function getCollections() {
    const connection = await ensureDashboardMongoConnection();
    return {
        attacks: connection.models.SuspectedAttack || connection.model('SuspectedAttack', freeFormSchema, ATTACKS_COLLECTION),
        predictions: connection.models.SuspectedPrediction || connection.model('SuspectedPrediction', freeFormSchema, PREDICTIONS_COLLECTION),
    };
}

function pendingFilter() {
    return {
        $or: [
            { review_status: { $exists: false } },
            { review_status: null },
            { review_status: 'pending_review' },
            { label_status: 'pending_review' },
        ],
    };
}

function filterByStatus(status) {
    if (status === 'confirmed') {
        return { review_status: 'confirmed' };
    }
    if (status === 'false_positive') {
        return { review_status: 'false_positive' };
    }
    if (status === 'all') {
        return {};
    }
    return pendingFilter();
}

function sortRecords(records) {
    const priority = {
        pending_review: 0,
        confirmed: 1,
        false_positive: 2,
    };

    return records.sort((left, right) => {
        const statusDiff = (priority[reviewStatusOf(left)] ?? 9) - (priority[reviewStatusOf(right)] ?? 9);
        if (statusDiff !== 0) return statusDiff;

        const scoreDiff = safeNumber(right.attack_score) - safeNumber(left.attack_score);
        if (scoreDiff !== 0) return scoreDiff;

        return String(right.event_time || '').localeCompare(String(left.event_time || ''));
    });
}

async function listSuspectedAttacks({ status = 'pending', limit = 40 } = {}) {
    const { attacks } = await getCollections();
    const normalizedLimit = Math.max(1, Math.min(100, safeInt(limit, 40) || 40));
    const query = filterByStatus(status);

    const [records, pendingCount, confirmedCount, falsePositiveCount, totalCount] = await Promise.all([
        attacks.find(query).sort({ event_time: -1, attack_score: -1 }).limit(normalizedLimit).lean(),
        attacks.countDocuments(pendingFilter()),
        attacks.countDocuments({ review_status: 'confirmed' }),
        attacks.countDocuments({ review_status: 'false_positive' }),
        attacks.countDocuments({}),
    ]);

    const sorted = sortRecords(records).map(buildRecord);

    return {
        items: sorted,
        summary: {
            total: totalCount,
            pending: pendingCount,
            confirmed: confirmedCount,
            falsePositive: falsePositiveCount,
            displayed: sorted.length,
        },
    };
}

async function reviewSuspectedAttack({ recordKey, decision, reviewer = DASHBOARD_REVIEWER, notes = '' }) {
    const normalizedDecision = String(decision || '').trim().toLowerCase();
    if (!['confirmed', 'false_positive'].includes(normalizedDecision)) {
        throw new Error('Unsupported review decision');
    }

    const selector = buildSelector(recordKey);
    const { attacks, predictions } = await getCollections();
    const reviewedAt = new Date().toISOString();
    const isConfirmedAttack = normalizedDecision === 'confirmed';
    const payload = {
        review_status: normalizedDecision,
        label: isConfirmedAttack ? 1 : 0,
        label_source: 'human_in_the_loop',
        label_status: 'confirmed_human',
        label_confidence: 1.0,
        reviewed_by: reviewer,
        reviewed_at: reviewedAt,
        ground_truth_label: isConfirmedAttack ? 1 : 0,
    };

    if (!isConfirmedAttack) {
        payload.ground_truth_label_name = 'benign';
    }

    if (notes) {
        payload.review_notes = String(notes).trim();
    }

    const [attackResult, predictionResult] = await Promise.all([
        attacks.updateMany(selector, { $set: payload }),
        predictions.updateMany(selector, { $set: payload }),
    ]);

    if ((attackResult.matchedCount || 0) === 0 && (predictionResult.matchedCount || 0) === 0) {
        throw new Error('Suspicious record not found');
    }

    return {
        reviewStatus: normalizedDecision,
        attacksUpdated: attackResult.modifiedCount || 0,
        predictionsUpdated: predictionResult.modifiedCount || 0,
        reviewedAt,
    };
}

module.exports = {
    listSuspectedAttacks,
    reviewSuspectedAttack,
};
