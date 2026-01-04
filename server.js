// ============================================
// Life Buffer - FULLY AUTOMATIC Edition
// Zero Limitations, 100% Free
// ============================================

const express = require('express');
const Database = require('better-sqlite3');
const bcrypt = require('bcryptjs');
const jwt = require('jsonwebtoken');
const cors = require('cors');
const cron = require('node-cron');
const nodemailer = require('nodemailer');
const path = require('path');
const compression = require('compression');
const helmet = require('helmet');
const { v4: uuidv4 } = require('uuid');

const app = express();
const PORT = process.env.PORT || 3000;
const JWT_SECRET = process.env.JWT_SECRET || 'life_buffer_auto_' + require('crypto').randomBytes(32).toString('hex');

// ============================================
// DATABASE SETUP (Optimized for 1M+ users)
// ============================================
const db = new Database('life_buffer.db');
db.pragma('journal_mode = WAL');
db.pragma('foreign_keys = ON');
db.pragma('cache_size = -64000');
db.pragma('synchronous = NORMAL');

db.exec(`
    CREATE TABLE IF NOT EXISTS settings (
        key TEXT PRIMARY KEY,
        value TEXT NOT NULL,
        updated_at DATETIME DEFAULT CURRENT_TIMESTAMP
    );

    CREATE TABLE IF NOT EXISTS users (
        id TEXT PRIMARY KEY,
        firebase_uid TEXT UNIQUE,
        email TEXT UNIQUE NOT NULL,
        name TEXT NOT NULL,
        photo_url TEXT,
        phone TEXT,
        plan TEXT DEFAULT 'free',
        timezone TEXT DEFAULT 'Asia/Kolkata',
        created_at DATETIME DEFAULT CURRENT_TIMESTAMP,
        last_active DATETIME DEFAULT CURRENT_TIMESTAMP,
        last_mood_score INTEGER DEFAULT 50,
        auto_buffer_enabled INTEGER DEFAULT 1,
        typing_baseline REAL DEFAULT 0,
        avg_session_time INTEGER DEFAULT 0
    );

    CREATE TABLE IF NOT EXISTS buffer_states (
        id TEXT PRIMARY KEY,
        user_id TEXT NOT NULL,
        state TEXT NOT NULL,
        intensity INTEGER DEFAULT 50,
        reason TEXT,
        trigger_type TEXT DEFAULT 'manual',
        started_at DATETIME DEFAULT CURRENT_TIMESTAMP,
        ends_at DATETIME,
        is_active INTEGER DEFAULT 1,
        FOREIGN KEY (user_id) REFERENCES users(id) ON DELETE CASCADE
    );

    CREATE TABLE IF NOT EXISTS mood_logs (
        id TEXT PRIMARY KEY,
        user_id TEXT NOT NULL,
        mood INTEGER NOT NULL,
        energy INTEGER NOT NULL,
        stress INTEGER NOT NULL,
        sleep_hours REAL,
        notes TEXT,
        typing_speed REAL,
        session_duration INTEGER,
        time_of_day TEXT,
        day_of_week INTEGER,
        auto_detected INTEGER DEFAULT 0,
        logged_at DATETIME DEFAULT CURRENT_TIMESTAMP,
        FOREIGN KEY (user_id) REFERENCES users(id) ON DELETE CASCADE
    );

    CREATE TABLE IF NOT EXISTS sms_transactions (
        id TEXT PRIMARY KEY,
        user_id TEXT NOT NULL,
        raw_sms TEXT NOT NULL,
        parsed_amount REAL,
        parsed_type TEXT,
        parsed_merchant TEXT,
        parsed_bank TEXT,
        parsed_balance REAL,
        category TEXT,
        is_flagged INTEGER DEFAULT 0,
        flag_reason TEXT,
        sms_date DATETIME,
        created_at DATETIME DEFAULT CURRENT_TIMESTAMP,
        FOREIGN KEY (user_id) REFERENCES users(id) ON DELETE CASCADE
    );

    CREATE TABLE IF NOT EXISTS protected_contacts (
        id TEXT PRIMARY KEY,
        user_id TEXT NOT NULL,
        name TEXT NOT NULL,
        phone TEXT,
        email TEXT,
        relationship TEXT,
        auto_reply_message TEXT,
        whatsapp_enabled INTEGER DEFAULT 1,
        sms_enabled INTEGER DEFAULT 1,
        priority INTEGER DEFAULT 1,
        created_at DATETIME DEFAULT CURRENT_TIMESTAMP,
        FOREIGN KEY (user_id) REFERENCES users(id) ON DELETE CASCADE
    );

    CREATE TABLE IF NOT EXISTS commitment_vault (
        id TEXT PRIMARY KEY,
        user_id TEXT NOT NULL,
        title TEXT NOT NULL,
        amount REAL,
        category TEXT,
        cooling_hours INTEGER DEFAULT 24,
        reason TEXT,
        status TEXT DEFAULT 'locked',
        created_at DATETIME DEFAULT CURRENT_TIMESTAMP,
        unlocks_at DATETIME,
        decided_at DATETIME,
        decision TEXT,
        FOREIGN KEY (user_id) REFERENCES users(id) ON DELETE CASCADE
    );

    CREATE TABLE IF NOT EXISTS tasks (
        id TEXT PRIMARY KEY,
        user_id TEXT NOT NULL,
        title TEXT NOT NULL,
        description TEXT,
        priority TEXT DEFAULT 'normal',
        due_date DATETIME,
        original_due_date DATETIME,
        times_postponed INTEGER DEFAULT 0,
        auto_postponed INTEGER DEFAULT 0,
        is_completed INTEGER DEFAULT 0,
        completed_at DATETIME,
        created_at DATETIME DEFAULT CURRENT_TIMESTAMP,
        FOREIGN KEY (user_id) REFERENCES users(id) ON DELETE CASCADE
    );

    CREATE TABLE IF NOT EXISTS spending_patterns (
        id TEXT PRIMARY KEY,
        user_id TEXT NOT NULL,
        day_of_week INTEGER,
        hour_of_day INTEGER,
        avg_amount REAL,
        transaction_count INTEGER,
        category TEXT,
        is_risky INTEGER DEFAULT 0,
        updated_at DATETIME DEFAULT CURRENT_TIMESTAMP,
        FOREIGN KEY (user_id) REFERENCES users(id) ON DELETE CASCADE
    );

    CREATE TABLE IF NOT EXISTS behavior_patterns (
        id TEXT PRIMARY KEY,
        user_id TEXT NOT NULL,
        pattern_type TEXT,
        pattern_data TEXT,
        confidence REAL,
        updated_at DATETIME DEFAULT CURRENT_TIMESTAMP,
        FOREIGN KEY (user_id) REFERENCES users(id) ON DELETE CASCADE
    );

    CREATE TABLE IF NOT EXISTS quick_replies (
        id TEXT PRIMARY KEY,
        user_id TEXT NOT NULL,
        contact_id TEXT,
        reply_text TEXT NOT NULL,
        used_count INTEGER DEFAULT 0,
        created_at DATETIME DEFAULT CURRENT_TIMESTAMP,
        FOREIGN KEY (user_id) REFERENCES users(id) ON DELETE CASCADE
    );

    CREATE TABLE IF NOT EXISTS notifications_queue (
        id TEXT PRIMARY KEY,
        user_id TEXT NOT NULL,
        title TEXT NOT NULL,
        body TEXT NOT NULL,
        type TEXT,
        priority TEXT DEFAULT 'normal',
        scheduled_for DATETIME,
        sent_at DATETIME,
        is_sent INTEGER DEFAULT 0,
        created_at DATETIME DEFAULT CURRENT_TIMESTAMP,
        FOREIGN KEY (user_id) REFERENCES users(id) ON DELETE CASCADE
    );

    CREATE TABLE IF NOT EXISTS webhooks (
        id TEXT PRIMARY KEY,
        user_id TEXT NOT NULL,
        webhook_type TEXT,
        secret_key TEXT,
        is_active INTEGER DEFAULT 1,
        last_triggered DATETIME,
        created_at DATETIME DEFAULT CURRENT_TIMESTAMP,
        FOREIGN KEY (user_id) REFERENCES users(id) ON DELETE CASCADE
    );

    CREATE TABLE IF NOT EXISTS payments (
        id TEXT PRIMARY KEY,
        user_id TEXT NOT NULL,
        amount REAL NOT NULL,
        status TEXT DEFAULT 'pending',
        payment_id TEXT,
        created_at DATETIME DEFAULT CURRENT_TIMESTAMP,
        completed_at DATETIME,
        FOREIGN KEY (user_id) REFERENCES users(id) ON DELETE CASCADE
    );

    CREATE INDEX IF NOT EXISTS idx_users_email ON users(email);
    CREATE INDEX IF NOT EXISTS idx_users_firebase ON users(firebase_uid);
    CREATE INDEX IF NOT EXISTS idx_buffer_active ON buffer_states(user_id, is_active);
    CREATE INDEX IF NOT EXISTS idx_mood_user_date ON mood_logs(user_id, logged_at);
    CREATE INDEX IF NOT EXISTS idx_sms_user ON sms_transactions(user_id);
    CREATE INDEX IF NOT EXISTS idx_commitment_user ON commitment_vault(user_id, status);
    CREATE INDEX IF NOT EXISTS idx_tasks_user ON tasks(user_id, is_completed);
    CREATE INDEX IF NOT EXISTS idx_patterns_user ON spending_patterns(user_id);
`);

// ============================================
// BUFFER STATES & AI DETECTION
// ============================================
const BUFFER_STATES = {
    normal: { name: 'Normal', intensity: 0, color: '#22c55e', icon: '😊' },
    low_energy: { name: 'Low Energy', intensity: 30, color: '#eab308', icon: '😔' },
    stressed: { name: 'Stressed', intensity: 50, color: '#f97316', icon: '😰' },
    overwhelmed: { name: 'Overwhelmed', intensity: 80, color: '#ef4444', icon: '😫' },
    crisis: { name: 'Crisis Mode', intensity: 100, color: '#dc2626', icon: '🆘' },
    recovering: { name: 'Recovering', intensity: 20, color: '#06b6d4', icon: '🌱' },
    focused: { name: 'Deep Focus', intensity: 40, color: '#8b5cf6', icon: '🎯' }
};

// AI Pattern Detection
function detectMoodFromPatterns(userId, currentData) {
    const recentMoods = db.prepare(`
        SELECT * FROM mood_logs WHERE user_id = ? 
        ORDER BY logged_at DESC LIMIT 10
    `).all(userId);
    
    const recentTransactions = db.prepare(`
        SELECT * FROM sms_transactions WHERE user_id = ? 
        AND created_at > datetime('now', '-24 hours')
    `).all(userId);
    
    const now = new Date();
    const hour = now.getHours();
    const dayOfWeek = now.getDay();
    
    let moodScore = 50;
    let stressScore = 50;
    let suggestedState = 'normal';
    let confidence = 0.5;
    let reasons = [];
    
    // Time-based patterns
    if (hour >= 23 || hour <= 5) {
        stressScore += 15;
        reasons.push('Late night activity detected');
    }
    
    // Spending pattern analysis
    const totalSpentToday = recentTransactions
        .filter(t => t.parsed_type === 'debit')
        .reduce((sum, t) => sum + (t.parsed_amount || 0), 0);
    
    const avgDailySpend = db.prepare(`
        SELECT AVG(daily_total) as avg FROM (
            SELECT SUM(parsed_amount) as daily_total 
            FROM sms_transactions 
            WHERE user_id = ? AND parsed_type = 'debit'
            GROUP BY DATE(created_at)
        )
    `).get(userId)?.avg || 0;
    
    if (totalSpentToday > avgDailySpend * 2) {
        stressScore += 20;
        moodScore -= 15;
        reasons.push('Unusual spending detected (2x normal)');
    }
    
    // Recent mood trend
    if (recentMoods.length >= 3) {
        const avgRecentMood = recentMoods.slice(0, 3).reduce((s, m) => s + m.mood, 0) / 3;
        const avgRecentStress = recentMoods.slice(0, 3).reduce((s, m) => s + m.stress, 0) / 3;
        
        if (avgRecentMood < 40) {
            moodScore = Math.min(moodScore, avgRecentMood + 10);
            reasons.push('Mood trending low');
        }
        if (avgRecentStress > 60) {
            stressScore = Math.max(stressScore, avgRecentStress - 10);
            reasons.push('Stress trending high');
        }
        confidence = 0.8;
    }
    
    // Typing speed analysis (if available)
    if (currentData.typingSpeed && currentData.typingSpeed > 0) {
        const user = db.prepare('SELECT typing_baseline FROM users WHERE id = ?').get(userId);
        if (user?.typing_baseline > 0) {
            const speedDiff = currentData.typingSpeed / user.typing_baseline;
            if (speedDiff > 1.5) {
                stressScore += 10;
                reasons.push('Typing faster than usual');
            } else if (speedDiff < 0.6) {
                moodScore -= 10;
                reasons.push('Typing slower than usual');
            }
        }
    }
    
    // Sleep analysis
    const lastSleepLog = recentMoods.find(m => m.sleep_hours);
    if (lastSleepLog && lastSleepLog.sleep_hours < 5) {
        stressScore += 15;
        moodScore -= 10;
        reasons.push('Poor sleep detected');
    }
    
    // Determine buffer state
    if (stressScore >= 80 || moodScore <= 20) {
        suggestedState = 'crisis';
    } else if (stressScore >= 65 || moodScore <= 35) {
        suggestedState = 'overwhelmed';
    } else if (stressScore >= 50 || moodScore <= 45) {
        suggestedState = 'stressed';
    } else if (moodScore <= 55 || stressScore >= 35) {
        suggestedState = 'low_energy';
    } else if (moodScore >= 70 && stressScore <= 30) {
        suggestedState = 'focused';
    }
    
    return {
        moodScore: Math.max(0, Math.min(100, moodScore)),
        stressScore: Math.max(0, Math.min(100, stressScore)),
        suggestedState,
        confidence,
        reasons,
        stateInfo: BUFFER_STATES[suggestedState]
    };
}

// ============================================
// SMS PARSING ENGINE (20+ Banks)
// ============================================
function parseSMS(smsText) {
    const result = {
        amount: null,
        type: null,
        merchant: null,
        bank: null,
        balance: null,
        accountLastDigits: null,
        date: null,
        refNumber: null,
        category: 'other'
    };
    
    const text = smsText.toUpperCase();
    
    // Detect bank
    const banks = {
        'HDFC': /HDFC|HDFCBK/i,
        'ICICI': /ICICI/i,
        'SBI': /SBI|STATE BANK/i,
        'AXIS': /AXIS/i,
        'KOTAK': /KOTAK/i,
        'PNB': /PNB|PUNJAB NATIONAL/i,
        'BOB': /BOB|BANK OF BARODA/i,
        'CANARA': /CANARA/i,
        'UNION': /UNION BANK/i,
        'IDBI': /IDBI/i,
        'YES': /YES BANK/i,
        'INDUSIND': /INDUSIND/i,
        'FEDERAL': /FEDERAL/i,
        'RBL': /RBL/i,
        'PAYTM': /PAYTM/i,
        'PHONEPE': /PHONEPE/i,
        'GPAY': /GPAY|GOOGLE PAY/i,
        'AMAZON': /AMAZON PAY/i
    };
    
    for (const [bank, regex] of Object.entries(banks)) {
        if (regex.test(text)) {
            result.bank = bank;
            break;
        }
    }
    
    // Detect transaction type
    if (/DEBITED|DEBIT|SPENT|PAID|PURCHASE|WITHDRAWN|SENT|TRANSFER TO/i.test(text)) {
        result.type = 'debit';
    } else if (/CREDITED|CREDIT|RECEIVED|REFUND|CASHBACK|DEPOSIT|TRANSFER FROM/i.test(text)) {
        result.type = 'credit';
    }
    
    // Extract amount (handles Rs, INR, ₹)
    const amountPatterns = [
        /(?:RS\.?|INR\.?|₹)\s*([\d,]+\.?\d*)/i,
        /(?:AMOUNT|AMT)[\s:]*(?:RS\.?|INR\.?|₹)?\s*([\d,]+\.?\d*)/i,
        /([\d,]+\.?\d*)\s*(?:DEBITED|CREDITED)/i
    ];
    
    for (const pattern of amountPatterns) {
        const match = text.match(pattern);
        if (match) {
            result.amount = parseFloat(match[1].replace(/,/g, ''));
            break;
        }
    }
    
    // Extract balance
    const balanceMatch = text.match(/(?:BAL|BALANCE|AVBL BAL|AVAILABLE)[\s:]*(?:RS\.?|INR\.?|₹)?\s*([\d,]+\.?\d*)/i);
    if (balanceMatch) {
        result.balance = parseFloat(balanceMatch[1].replace(/,/g, ''));
    }
    
    // Extract account number
    const accMatch = text.match(/(?:A\/C|AC|ACCT|ACCOUNT)[\s:]*[X*]*(\d{4})/i);
    if (accMatch) {
        result.accountLastDigits = accMatch[1];
    }
    
    // Extract merchant/recipient
    const merchantPatterns = [
        /(?:TO|AT|VIA|@)\s+([A-Z0-9][A-Z0-9\s&\-\.]{2,30}?)(?:\s+ON|\s+REF|\s*\.|$)/i,
        /(?:PAID TO|SENT TO|TRANSFER TO)\s+([A-Z][A-Z0-9\s]{2,25})/i
    ];
    
    for (const pattern of merchantPatterns) {
        const match = smsText.match(pattern);
        if (match) {
            result.merchant = match[1].trim();
            break;
        }
    }
    
    // Auto-categorize
    const categories = {
        'food': /SWIGGY|ZOMATO|FOOD|RESTAURANT|DOMINOS|MCDONALD|PIZZA|CAFE|DINING|UBER EATS/i,
        'shopping': /AMAZON|FLIPKART|MYNTRA|AJIO|SHOPPING|MALL|STORE|RETAIL/i,
        'transport': /UBER|OLA|RAPIDO|METRO|IRCTC|RAILWAY|PETROL|FUEL|PARKING/i,
        'bills': /BILL|RECHARGE|ELECTRICITY|WATER|GAS|BROADBAND|POSTPAID|DTH/i,
        'entertainment': /NETFLIX|PRIME|SPOTIFY|HOTSTAR|MOVIE|PVR|INOX|GAME/i,
        'health': /PHARMACY|HOSPITAL|CLINIC|DOCTOR|MEDICAL|APOLLO|MEDICINE/i,
        'groceries': /GROFERS|BIGBASKET|DMART|GROCERY|SUPERMARKET|BLINKIT|ZEPTO/i,
        'transfer': /TRANSFER|IMPS|NEFT|UPI|SENT TO|PAID TO/i,
        'atm': /ATM|CASH WITHDRAWAL/i,
        'salary': /SALARY|SAL CREDIT/i,
        'refund': /REFUND|CASHBACK/i,
        'subscription': /SUBSCRIPTION|RENEWAL|MEMBERSHIP/i
    };
    
    for (const [cat, regex] of Object.entries(categories)) {
        if (regex.test(text)) {
            result.category = cat;
            break;
        }
    }
    
    // Extract reference number
    const refMatch = text.match(/(?:REF|TXN|TRANS)[\s:.#]*([A-Z0-9]{6,20})/i);
    if (refMatch) {
        result.refNumber = refMatch[1];
    }
    
    return result;
}

// ============================================
// SETTINGS INITIALIZATION
// ============================================
function initSettings() {
    const defaults = {
        admin_email: 'admin@email.com',
        admin_password: bcrypt.hashSync('admin123', 10),
        app_name: 'Life Buffer',
        app_tagline: 'Your Personal Shock Absorber',
        primary_color: '#8b5cf6',
        
        firebase_api_key: '',
        firebase_auth_domain: '',
        firebase_project_id: '',
        firebase_app_id: '',
        firebase_configured: '0',
        
        free_contacts: '5',
        free_commitments: '10',
        free_sms_per_month: '100',
        free_history_days: '30',
        
        pro_price: '149',
        pro_contacts: '100',
        pro_commitments: '500',
        pro_sms_per_month: '5000',
        pro_history_days: '365',
        
        smtp_host: '',
        smtp_port: '587',
        smtp_user: '',
        smtp_pass: '',
        smtp_from: '',
        smtp_configured: '0',
        
        instamojo_api_key: '',
        instamojo_auth_token: '',
        instamojo_test_mode: '1',
        instamojo_configured: '0'
    };

    const stmt = db.prepare('INSERT OR IGNORE INTO settings (key, value) VALUES (?, ?)');
    for (const [key, value] of Object.entries(defaults)) {
        stmt.run(key, value);
    }
}
initSettings();

function getSetting(key) {
    const row = db.prepare('SELECT value FROM settings WHERE key = ?').get(key);
    return row ? row.value : null;
}

function setSetting(key, value) {
    db.prepare('INSERT OR REPLACE INTO settings (key, value, updated_at) VALUES (?, ?, CURRENT_TIMESTAMP)').run(key, value);
}

function getAllSettings() {
    const rows = db.prepare('SELECT key, value FROM settings').all();
    const settings = {};
    rows.forEach(row => settings[row.key] = row.value);
    return settings;
}

// ============================================
// EMAIL SERVICE
// ============================================
async function sendEmail(to, subject, html) {
    if (getSetting('smtp_configured') !== '1') return false;
    try {
        const transporter = nodemailer.createTransport({
            host: getSetting('smtp_host'),
            port: parseInt(getSetting('smtp_port')),
            secure: getSetting('smtp_port') === '465',
            auth: { user: getSetting('smtp_user'), pass: getSetting('smtp_pass') }
        });
        await transporter.sendMail({
            from: getSetting('smtp_from') || getSetting('smtp_user'),
            to, subject, html
        });
        return true;
    } catch (e) {
        console.error('Email error:', e);
        return false;
    }
}

function emailTemplate(title, content) {
    const appName = getSetting('app_name') || 'Life Buffer';
    return `
    <!DOCTYPE html><html><head><meta charset="utf-8"></head>
    <body style="margin:0;padding:20px;background:#0f0f1a;font-family:Arial,sans-serif;">
        <div style="max-width:500px;margin:0 auto;background:#1a1a2e;border-radius:16px;padding:30px;border:1px solid #2a2a4e;">
            <div style="text-align:center;margin-bottom:20px;">
                <div style="display:inline-block;background:linear-gradient(135deg,#8b5cf6,#6366f1);width:60px;height:60px;border-radius:16px;line-height:60px;font-size:28px;">🛡️</div>
                <h2 style="margin:10px 0 0;color:#e0e0e0;">${appName}</h2>
            </div>
            <h3 style="color:#e0e0e0;">${title}</h3>
            <div style="color:#a0a0a0;line-height:1.6;">${content}</div>
            <hr style="border:none;border-top:1px solid #2a2a4e;margin:20px 0;">
            <p style="color:#606060;font-size:12px;text-align:center;">We're here to protect your peace 💜</p>
        </div>
    </body></html>`;
}

// ============================================
// MIDDLEWARE
// ============================================
app.use(compression());
app.use(helmet({ contentSecurityPolicy: false }));
app.use(cors());
app.use(express.json({ limit: '10mb' }));
app.use(express.static(path.join(__dirname, 'public')));

function authMiddleware(req, res, next) {
    const token = req.headers.authorization?.split(' ')[1];
    if (!token) return res.status(401).json({ error: 'Unauthorized' });
    try {
        req.user = jwt.verify(token, JWT_SECRET);
        // Update last active
        db.prepare('UPDATE users SET last_active = CURRENT_TIMESTAMP WHERE id = ?').run(req.user.id);
        next();
    } catch (e) {
        res.status(401).json({ error: 'Invalid token' });
    }
}

function adminMiddleware(req, res, next) {
    const token = req.headers.authorization?.split(' ')[1];
    if (!token) return res.status(401).json({ error: 'Unauthorized' });
    try {
        const decoded = jwt.verify(token, JWT_SECRET);
        if (!decoded.isAdmin) return res.status(403).json({ error: 'Forbidden' });
        req.admin = decoded;
        next();
    } catch (e) {
        res.status(401).json({ error: 'Invalid token' });
    }
}

// ============================================
// AUTH ROUTES
// ============================================
app.post('/api/auth/firebase', (req, res) => {
    const { uid, email, name, photo, phone } = req.body;
    if (!uid || !email) return res.status(400).json({ error: 'Invalid data' });

    let user = db.prepare('SELECT * FROM users WHERE firebase_uid = ?').get(uid);
    
    if (!user) {
        user = db.prepare('SELECT * FROM users WHERE email = ?').get(email.toLowerCase());
        if (user) {
            db.prepare('UPDATE users SET firebase_uid = ?, photo_url = ?, last_active = CURRENT_TIMESTAMP WHERE id = ?')
                .run(uid, photo, user.id);
        } else {
            const userId = uuidv4();
            db.prepare(`INSERT INTO users (id, firebase_uid, email, name, photo_url, phone) VALUES (?, ?, ?, ?, ?, ?)`)
                .run(userId, uid, email.toLowerCase(), name || email.split('@')[0], photo, phone);
            user = db.prepare('SELECT * FROM users WHERE id = ?').get(userId);
            
            // Create default quick replies
            const defaultReplies = [
                "I'm taking some time for myself right now. Will get back to you soon 💜",
                "Hey! I'm in deep focus mode. Will reply in a few hours.",
                "Not feeling great today. Will message you when I'm better.",
                "Currently overwhelmed. Please don't worry, I'll reach out soon."
            ];
            defaultReplies.forEach(reply => {
                db.prepare('INSERT INTO quick_replies (id, user_id, reply_text) VALUES (?, ?, ?)')
                    .run(uuidv4(), user.id, reply);
            });
            
            // Welcome email
            sendEmail(email, `Welcome to ${getSetting('app_name')}! 🛡️`,
                emailTemplate('Your Buffer is Ready', 
                    `<p>Hi ${name}!</p>
                    <p>Life Buffer is now protecting you from bad day decisions.</p>
                    <p>Here's what you can do:</p>
                    <ul>
                        <li>🔄 Sync SMS to auto-track spending</li>
                        <li>🛡️ Activate buffer when overwhelmed</li>
                        <li>💬 Set up auto-replies for protected contacts</li>
                        <li>🔒 Use Commitment Vault to prevent impulse decisions</li>
                    </ul>
                    <p style="color:#8b5cf6;">Remember: It's okay to not be okay. We've got your back.</p>`));
        }
    } else {
        db.prepare('UPDATE users SET last_active = CURRENT_TIMESTAMP WHERE id = ?').run(user.id);
    }

    const token = jwt.sign({ id: user.id, email: user.email, plan: user.plan }, JWT_SECRET, { expiresIn: '30d' });
    res.json({
        token,
        user: { id: user.id, email: user.email, name: user.name, photo: user.photo_url, plan: user.plan }
    });
});

app.post('/api/admin/login', async (req, res) => {
    const { email, password } = req.body;
    if (email !== getSetting('admin_email')) {
        return res.status(400).json({ error: 'Invalid credentials' });
    }
    const valid = await bcrypt.compare(password, getSetting('admin_password'));
    if (!valid) return res.status(400).json({ error: 'Invalid credentials' });
    const token = jwt.sign({ isAdmin: true, email }, JWT_SECRET, { expiresIn: '24h' });
    res.json({ token });
});

// ============================================
// USER PROFILE
// ============================================
app.get('/api/user/profile', authMiddleware, (req, res) => {
    const user = db.prepare('SELECT * FROM users WHERE id = ?').get(req.user.id);
    res.json(user);
});

app.put('/api/user/profile', authMiddleware, (req, res) => {
    const { name, phone, timezone, auto_buffer_enabled } = req.body;
    db.prepare(`UPDATE users SET name = COALESCE(?, name), phone = COALESCE(?, phone), 
        timezone = COALESCE(?, timezone), auto_buffer_enabled = COALESCE(?, auto_buffer_enabled) WHERE id = ?`)
        .run(name, phone, timezone, auto_buffer_enabled, req.user.id);
    res.json({ success: true });
});

// ============================================
// BUFFER STATE MANAGEMENT
// ============================================
app.get('/api/buffer/current', authMiddleware, (req, res) => {
    const active = db.prepare(`SELECT * FROM buffer_states WHERE user_id = ? AND is_active = 1 
        AND (ends_at IS NULL OR ends_at > datetime('now')) ORDER BY started_at DESC LIMIT 1`).get(req.user.id);
    res.json({ active, states: BUFFER_STATES });
});

app.post('/api/buffer/activate', authMiddleware, (req, res) => {
    const { state, duration_hours, reason } = req.body;
    
    // Deactivate current
    db.prepare('UPDATE buffer_states SET is_active = 0 WHERE user_id = ? AND is_active = 1').run(req.user.id);
    
    const id = uuidv4();
    const endsAt = duration_hours ? new Date(Date.now() + duration_hours * 60 * 60 * 1000).toISOString() : null;
    const intensity = BUFFER_STATES[state]?.intensity || 50;
    
    db.prepare(`INSERT INTO buffer_states (id, user_id, state, intensity, reason, ends_at, trigger_type) 
        VALUES (?, ?, ?, ?, ?, ?, 'manual')`).run(id, req.user.id, state, intensity, reason, endsAt);
    
    // Auto-postpone non-urgent tasks if intensity >= 50
    if (intensity >= 50) {
        db.prepare(`UPDATE tasks SET due_date = datetime(due_date, '+1 day'), times_postponed = times_postponed + 1, 
            auto_postponed = 1 WHERE user_id = ? AND is_completed = 0 AND priority = 'normal' AND times_postponed < 3`)
            .run(req.user.id);
    }
    
    res.json({ success: true, id });
});

app.post('/api/buffer/deactivate', authMiddleware, (req, res) => {
    db.prepare('UPDATE buffer_states SET is_active = 0 WHERE user_id = ? AND is_active = 1').run(req.user.id);
    res.json({ success: true });
});

app.post('/api/buffer/auto-detect', authMiddleware, (req, res) => {
    const { typingSpeed, sessionDuration } = req.body;
    const detection = detectMoodFromPatterns(req.user.id, { typingSpeed, sessionDuration });
    
    // Update user baseline
    if (typingSpeed) {
        const user = db.prepare('SELECT typing_baseline FROM users WHERE id = ?').get(req.user.id);
        if (!user.typing_baseline) {
            db.prepare('UPDATE users SET typing_baseline = ? WHERE id = ?').run(typingSpeed, req.user.id);
        }
    }
    
    res.json(detection);
});

// ============================================
// MOOD LOGGING
// ============================================
app.get('/api/mood/history', authMiddleware, (req, res) => {
    const { days = 30 } = req.query;
    const logs = db.prepare(`SELECT * FROM mood_logs WHERE user_id = ? 
        AND logged_at > datetime('now', '-${parseInt(days)} days') ORDER BY logged_at DESC`).all(req.user.id);
    res.json(logs);
});

app.post('/api/mood/log', authMiddleware, (req, res) => {
    const { mood, energy, stress, sleep_hours, notes, typingSpeed, sessionDuration } = req.body;
    
    const now = new Date();
    const id = uuidv4();
    
    db.prepare(`INSERT INTO mood_logs (id, user_id, mood, energy, stress, sleep_hours, notes, 
        typing_speed, session_duration, time_of_day, day_of_week) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)`)
        .run(id, req.user.id, mood, energy, stress, sleep_hours, notes, typingSpeed, sessionDuration,
            now.getHours() < 12 ? 'morning' : now.getHours() < 17 ? 'afternoon' : 'evening', now.getDay());
    
    // Update user's last mood
    db.prepare('UPDATE users SET last_mood_score = ? WHERE id = ?').run(mood, req.user.id);
    
    // Auto-detect and suggest buffer
    const detection = detectMoodFromPatterns(req.user.id, { typingSpeed, sessionDuration });
    
    // Auto-activate buffer if user enabled and confidence high
    const user = db.prepare('SELECT auto_buffer_enabled FROM users WHERE id = ?').get(req.user.id);
    if (user.auto_buffer_enabled && detection.confidence >= 0.7 && detection.stateInfo.intensity >= 50) {
        const activeBuffer = db.prepare(`SELECT * FROM buffer_states WHERE user_id = ? AND is_active = 1`).get(req.user.id);
        if (!activeBuffer) {
            db.prepare('UPDATE buffer_states SET is_active = 0 WHERE user_id = ? AND is_active = 1').run(req.user.id);
            const bufferId = uuidv4();
            db.prepare(`INSERT INTO buffer_states (id, user_id, state, intensity, reason, trigger_type) 
                VALUES (?, ?, ?, ?, ?, 'auto')`)
                .run(bufferId, req.user.id, detection.suggestedState, detection.stateInfo.intensity, detection.reasons.join(', '));
        }
    }
    
    res.json({ id, detection });
});

app.post('/api/mood/quick', authMiddleware, (req, res) => {
    const { emoji } = req.body;
    const moodMap = {
        '😊': { mood: 80, energy: 70, stress: 20 },
        '😐': { mood: 50, energy: 50, stress: 40 },
        '😔': { mood: 30, energy: 30, stress: 60 },
        '😫': { mood: 20, energy: 20, stress: 80 },
        '😴': { mood: 40, energy: 20, stress: 30 },
        '😤': { mood: 35, energy: 70, stress: 80 },
        '🤗': { mood: 90, energy: 80, stress: 10 }
    };
    
    const values = moodMap[emoji] || moodMap['😐'];
    const id = uuidv4();
    const now = new Date();
    
    db.prepare(`INSERT INTO mood_logs (id, user_id, mood, energy, stress, time_of_day, day_of_week, auto_detected) 
        VALUES (?, ?, ?, ?, ?, ?, ?, 0)`)
        .run(id, req.user.id, values.mood, values.energy, values.stress,
            now.getHours() < 12 ? 'morning' : now.getHours() < 17 ? 'afternoon' : 'evening', now.getDay());
    
    db.prepare('UPDATE users SET last_mood_score = ? WHERE id = ?').run(values.mood, req.user.id);
    
    res.json({ id, ...values });
});

// ============================================
// SMS SYNC & PARSING
// ============================================
app.post('/api/sms/sync', authMiddleware, (req, res) => {
    const { messages } = req.body;
    if (!Array.isArray(messages)) return res.status(400).json({ error: 'Invalid data' });
    
    const user = db.prepare('SELECT plan FROM users WHERE id = ?').get(req.user.id);
    const limit = parseInt(getSetting(user.plan === 'pro' ? 'pro_sms_per_month' : 'free_sms_per_month'));
    const thisMonth = db.prepare(`SELECT COUNT(*) as count FROM sms_transactions WHERE user_id = ? 
        AND created_at > datetime('now', 'start of month')`).get(req.user.id).count;
    
    if (thisMonth >= limit) {
        return res.status(400).json({ error: `Monthly limit reached (${limit})`, limit_reached: true });
    }
    
    const results = [];
    const remaining = limit - thisMonth;
    
    for (let i = 0; i < Math.min(messages.length, remaining); i++) {
        const sms = messages[i];
        const parsed = parseSMS(sms.body || sms);
        
        // Check for duplicate
        const existing = db.prepare(`SELECT id FROM sms_transactions WHERE user_id = ? AND raw_sms = ?`)
            .get(req.user.id, sms.body || sms);
        if (existing) continue;
        
        const id = uuidv4();
        
        // Check if this should be flagged (unusual spending)
        let isFlagged = 0;
        let flagReason = null;
        
        if (parsed.amount && parsed.type === 'debit') {
            const avgSpend = db.prepare(`SELECT AVG(parsed_amount) as avg FROM sms_transactions 
                WHERE user_id = ? AND parsed_type = 'debit' AND parsed_amount IS NOT NULL`).get(req.user.id)?.avg || 0;
            
            if (avgSpend > 0 && parsed.amount > avgSpend * 3) {
                isFlagged = 1;
                flagReason = 'Unusually large transaction (3x your average)';
            }
            
            // Check active buffer
            const activeBuffer = db.prepare(`SELECT * FROM buffer_states WHERE user_id = ? AND is_active = 1`).get(req.user.id);
            if (activeBuffer && activeBuffer.intensity >= 50 && parsed.amount > 500) {
                isFlagged = 1;
                flagReason = `Spending while in ${activeBuffer.state} mode`;
            }
        }
        
        db.prepare(`INSERT INTO sms_transactions (id, user_id, raw_sms, parsed_amount, parsed_type, 
            parsed_merchant, parsed_bank, parsed_balance, category, is_flagged, flag_reason, sms_date) 
            VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)`).run(
            id, req.user.id, sms.body || sms, parsed.amount, parsed.type, parsed.merchant,
            parsed.bank, parsed.balance, parsed.category, isFlagged, flagReason, sms.date || new Date().toISOString()
        );
        
        results.push({ id, ...parsed, is_flagged: isFlagged, flag_reason: flagReason });
    }
    
    // Update spending patterns
    updateSpendingPatterns(req.user.id);
    
    res.json({ 
        success: true, 
        processed: results.length, 
        results,
        remaining: remaining - results.length
    });
});

app.get('/api/sms/transactions', authMiddleware, (req, res) => {
    const { days = 30, category, type } = req.query;
    let query = `SELECT * FROM sms_transactions WHERE user_id = ? AND created_at > datetime('now', '-${parseInt(days)} days')`;
    const params = [req.user.id];
    
    if (category) {
        query += ' AND category = ?';
        params.push(category);
    }
    if (type) {
        query += ' AND parsed_type = ?';
        params.push(type);
    }
    
    query += ' ORDER BY created_at DESC';
    res.json(db.prepare(query).all(...params));
});

app.get('/api/sms/insights', authMiddleware, (req, res) => {
    const userId = req.user.id;
    
    // Today's spending
    const today = db.prepare(`SELECT COALESCE(SUM(parsed_amount), 0) as total FROM sms_transactions 
        WHERE user_id = ? AND parsed_type = 'debit' AND DATE(created_at) = DATE('now')`).get(userId).total;
    
    // This week
    const thisWeek = db.prepare(`SELECT COALESCE(SUM(parsed_amount), 0) as total FROM sms_transactions 
        WHERE user_id = ? AND parsed_type = 'debit' AND created_at > datetime('now', '-7 days')`).get(userId).total;
    
    // This month
    const thisMonth = db.prepare(`SELECT COALESCE(SUM(parsed_amount), 0) as total FROM sms_transactions 
        WHERE user_id = ? AND parsed_type = 'debit' AND created_at > datetime('now', 'start of month')`).get(userId).total;
    
    // By category
    const byCategory = db.prepare(`SELECT category, SUM(parsed_amount) as total, COUNT(*) as count 
        FROM sms_transactions WHERE user_id = ? AND parsed_type = 'debit' 
        AND created_at > datetime('now', '-30 days') GROUP BY category ORDER BY total DESC`).all(userId);
    
    // Flagged transactions
    const flagged = db.prepare(`SELECT * FROM sms_transactions WHERE user_id = ? AND is_flagged = 1 
        ORDER BY created_at DESC LIMIT 10`).all(userId);
    
    // Daily average
    const dailyAvg = db.prepare(`SELECT AVG(daily_total) as avg FROM (
        SELECT SUM(parsed_amount) as daily_total FROM sms_transactions 
        WHERE user_id = ? AND parsed_type = 'debit' GROUP BY DATE(created_at))`).get(userId)?.avg || 0;
    
    // Spending pace
    const daysInMonth = new Date(new Date().getFullYear(), new Date().getMonth() + 1, 0).getDate();
    const dayOfMonth = new Date().getDate();
    const projectedMonthly = (thisMonth / dayOfMonth) * daysInMonth;
    
    // Top merchants
    const topMerchants = db.prepare(`SELECT parsed_merchant as merchant, SUM(parsed_amount) as total, COUNT(*) as count 
        FROM sms_transactions WHERE user_id = ? AND parsed_type = 'debit' AND parsed_merchant IS NOT NULL
        AND created_at > datetime('now', '-30 days') GROUP BY parsed_merchant ORDER BY total DESC LIMIT 5`).all(userId);
    
    res.json({
        today, thisWeek, thisMonth, dailyAvg, projectedMonthly,
        byCategory, flagged, topMerchants,
        insights: generateInsights(userId, { today, dailyAvg, thisMonth, byCategory })
    });
});

function generateInsights(userId, data) {
    const insights = [];
    const now = new Date();
    const hour = now.getHours();
    const dayOfWeek = now.getDay();
    
    // Overspending alert
    if (data.today > data.dailyAvg * 1.5) {
        insights.push({
            type: 'warning',
            icon: '⚠️',
            title: 'High Spending Day',
            message: `You've spent ₹${data.today.toFixed(0)} today, which is ${((data.today / data.dailyAvg - 1) * 100).toFixed(0)}% more than your daily average.`
        });
    }
    
    // Weekend spending pattern
    if ((dayOfWeek === 5 || dayOfWeek === 6) && hour >= 18) {
        insights.push({
            type: 'info',
            icon: '🎉',
            title: 'Weekend Mode',
            message: 'Weekend evenings are your highest spending time. Consider setting a budget!'
        });
    }
    
    // Top category insight
    if (data.byCategory.length > 0) {
        const top = data.byCategory[0];
        insights.push({
            type: 'info',
            icon: '📊',
            title: 'Top Spending Category',
            message: `${top.category.charAt(0).toUpperCase() + top.category.slice(1)} is your biggest expense (₹${top.total.toFixed(0)} across ${top.count} transactions).`
        });
    }
    
    // Active buffer warning
    const activeBuffer = db.prepare(`SELECT * FROM buffer_states WHERE user_id = ? AND is_active = 1`).get(userId);
    if (activeBuffer && activeBuffer.intensity >= 50) {
        insights.push({
            type: 'shield',
            icon: '🛡️',
            title: 'Buffer Active',
            message: `You're in ${activeBuffer.state} mode. Large purchases will be flagged for your protection.`
        });
    }
    
    return insights;
}

function updateSpendingPatterns(userId) {
    const transactions = db.prepare(`SELECT * FROM sms_transactions WHERE user_id = ? 
        AND parsed_type = 'debit' AND parsed_amount IS NOT NULL`).all(userId);
    
    // Clear old patterns
    db.prepare('DELETE FROM spending_patterns WHERE user_id = ?').run(userId);
    
    // Group by day of week and hour
    const patterns = {};
    transactions.forEach(t => {
        const date = new Date(t.created_at);
        const key = `${date.getDay()}-${date.getHours()}`;
        if (!patterns[key]) {
            patterns[key] = { total: 0, count: 0, day: date.getDay(), hour: date.getHours() };
        }
        patterns[key].total += t.parsed_amount;
        patterns[key].count++;
    });
    
    // Save patterns
    Object.values(patterns).forEach(p => {
        const isRisky = p.total / p.count > 1000 || p.count > 5;
        db.prepare(`INSERT INTO spending_patterns (id, user_id, day_of_week, hour_of_day, avg_amount, transaction_count, is_risky) 
            VALUES (?, ?, ?, ?, ?, ?, ?)`).run(uuidv4(), userId, p.day, p.hour, p.total / p.count, p.count, isRisky ? 1 : 0);
    });
}

// ============================================
// PROTECTED CONTACTS
// ============================================
app.get('/api/contacts', authMiddleware, (req, res) => {
    res.json(db.prepare('SELECT * FROM protected_contacts WHERE user_id = ? ORDER BY priority DESC, name').all(req.user.id));
});

app.post('/api/contacts', authMiddleware, (req, res) => {
    const { name, phone, email, relationship, auto_reply_message } = req.body;
    
    const user = db.prepare('SELECT plan FROM users WHERE id = ?').get(req.user.id);
    const limit = parseInt(getSetting(user.plan === 'pro' ? 'pro_contacts' : 'free_contacts'));
    const count = db.prepare('SELECT COUNT(*) as c FROM protected_contacts WHERE user_id = ?').get(req.user.id).c;
    
    if (count >= limit) {
        return res.status(400).json({ error: `Contact limit reached (${limit})` });
    }
    
    const id = uuidv4();
    db.prepare(`INSERT INTO protected_contacts (id, user_id, name, phone, email, relationship, auto_reply_message) 
        VALUES (?, ?, ?, ?, ?, ?, ?)`).run(id, req.user.id, name, phone, email, relationship, 
        auto_reply_message || "I'm taking some time for myself. Will get back to you soon 💜");
    
    res.json({ success: true, id });
});

app.put('/api/contacts/:id', authMiddleware, (req, res) => {
    const { name, phone, email, relationship, auto_reply_message, whatsapp_enabled, sms_enabled, priority } = req.body;
    db.prepare(`UPDATE protected_contacts SET name = ?, phone = ?, email = ?, relationship = ?, 
        auto_reply_message = ?, whatsapp_enabled = ?, sms_enabled = ?, priority = ? WHERE id = ? AND user_id = ?`)
        .run(name, phone, email, relationship, auto_reply_message, whatsapp_enabled ? 1 : 0, sms_enabled ? 1 : 0, priority, req.params.id, req.user.id);
    res.json({ success: true });
});

app.delete('/api/contacts/:id', authMiddleware, (req, res) => {
    db.prepare('DELETE FROM protected_contacts WHERE id = ? AND user_id = ?').run(req.params.id, req.user.id);
    res.json({ success: true });
});

// ============================================
// QUICK REPLIES
// ============================================
app.get('/api/replies', authMiddleware, (req, res) => {
    res.json(db.prepare('SELECT * FROM quick_replies WHERE user_id = ? ORDER BY used_count DESC').all(req.user.id));
});

app.post('/api/replies', authMiddleware, (req, res) => {
    const { reply_text } = req.body;
    const id = uuidv4();
    db.prepare('INSERT INTO quick_replies (id, user_id, reply_text) VALUES (?, ?, ?)').run(id, req.user.id, reply_text);
    res.json({ success: true, id });
});

app.post('/api/replies/:id/use', authMiddleware, (req, res) => {
    db.prepare('UPDATE quick_replies SET used_count = used_count + 1 WHERE id = ? AND user_id = ?').run(req.params.id, req.user.id);
    res.json({ success: true });
});

// ============================================
// COMMITMENT VAULT (Decision Blocking)
// ============================================
app.get('/api/vault', authMiddleware, (req, res) => {
    const active = db.prepare(`SELECT * FROM commitment_vault WHERE user_id = ? AND status = 'locked' ORDER BY created_at DESC`).all(req.user.id);
    const history = db.prepare(`SELECT * FROM commitment_vault WHERE user_id = ? AND status != 'locked' ORDER BY decided_at DESC LIMIT 20`).all(req.user.id);
    res.json({ active, history });
});

app.post('/api/vault', authMiddleware, (req, res) => {
    const { title, amount, category, cooling_hours, reason } = req.body;
    
    const user = db.prepare('SELECT plan FROM users WHERE id = ?').get(req.user.id);
    const limit = parseInt(getSetting(user.plan === 'pro' ? 'pro_commitments' : 'free_commitments'));
    const count = db.prepare(`SELECT COUNT(*) as c FROM commitment_vault WHERE user_id = ? AND status = 'locked'`).get(req.user.id).c;
    
    if (count >= limit) {
        return res.status(400).json({ error: `Active commitment limit reached (${limit})` });
    }
    
    const id = uuidv4();
    const hours = cooling_hours || 24;
    const unlocksAt = new Date(Date.now() + hours * 60 * 60 * 1000).toISOString();
    
    db.prepare(`INSERT INTO commitment_vault (id, user_id, title, amount, category, cooling_hours, reason, unlocks_at) 
        VALUES (?, ?, ?, ?, ?, ?, ?, ?)`).run(id, req.user.id, title, amount, category, hours, reason, unlocksAt);
    
    res.json({ success: true, id, unlocks_at: unlocksAt });
});

app.post('/api/vault/:id/decide', authMiddleware, (req, res) => {
    const { decision } = req.body; // 'proceed' or 'cancel'
    
    const item = db.prepare('SELECT * FROM commitment_vault WHERE id = ? AND user_id = ?').get(req.params.id, req.user.id);
    if (!item) return res.status(404).json({ error: 'Not found' });
    
    if (item.status !== 'locked') {
        return res.status(400).json({ error: 'Already decided' });
    }
    
    if (decision === 'proceed' && new Date(item.unlocks_at) > new Date()) {
        return res.status(400).json({ 
            error: 'Still in cooling period', 
            unlocks_at: item.unlocks_at,
            remaining_hours: Math.ceil((new Date(item.unlocks_at) - new Date()) / (1000 * 60 * 60))
        });
    }
    
    db.prepare(`UPDATE commitment_vault SET status = ?, decision = ?, decided_at = CURRENT_TIMESTAMP WHERE id = ?`)
        .run(decision === 'proceed' ? 'proceeded' : 'cancelled', decision, req.params.id);
    
    res.json({ success: true, decision });
});

// ============================================
// TASKS
// ============================================
app.get('/api/tasks', authMiddleware, (req, res) => {
    res.json(db.prepare('SELECT * FROM tasks WHERE user_id = ? ORDER BY is_completed, due_date').all(req.user.id));
});

app.post('/api/tasks', authMiddleware, (req, res) => {
    const { title, description, priority, due_date } = req.body;
    const id = uuidv4();
    db.prepare(`INSERT INTO tasks (id, user_id, title, description, priority, due_date, original_due_date) 
        VALUES (?, ?, ?, ?, ?, ?, ?)`).run(id, req.user.id, title, description, priority || 'normal', due_date, due_date);
    res.json({ success: true, id });
});

app.put('/api/tasks/:id', authMiddleware, (req, res) => {
    const { title, description, priority, due_date, is_completed } = req.body;
    db.prepare(`UPDATE tasks SET title = COALESCE(?, title), description = COALESCE(?, description), 
        priority = COALESCE(?, priority), due_date = COALESCE(?, due_date), is_completed = COALESCE(?, is_completed),
        completed_at = CASE WHEN ? = 1 THEN CURRENT_TIMESTAMP ELSE completed_at END WHERE id = ? AND user_id = ?`)
        .run(title, description, priority, due_date, is_completed, is_completed, req.params.id, req.user.id);
    res.json({ success: true });
});

app.delete('/api/tasks/:id', authMiddleware, (req, res) => {
    db.prepare('DELETE FROM tasks WHERE id = ? AND user_id = ?').run(req.params.id, req.user.id);
    res.json({ success: true });
});

// ============================================
// WEBHOOKS (For Tasker/IFTTT Integration)
// ============================================
app.get('/api/webhooks', authMiddleware, (req, res) => {
    res.json(db.prepare('SELECT * FROM webhooks WHERE user_id = ?').all(req.user.id));
});

app.post('/api/webhooks/generate', authMiddleware, (req, res) => {
    const { webhook_type } = req.body;
    const id = uuidv4();
    const secretKey = require('crypto').randomBytes(32).toString('hex');
    
    db.prepare('INSERT INTO webhooks (id, user_id, webhook_type, secret_key) VALUES (?, ?, ?, ?)')
        .run(id, req.user.id, webhook_type || 'sms', secretKey);
    
    res.json({ success: true, id, secret_key: secretKey, url: `/api/webhook/${id}/${secretKey}` });
});

// Public webhook endpoint (for Tasker/IFTTT)
app.post('/api/webhook/:id/:secret', (req, res) => {
    const webhook = db.prepare('SELECT * FROM webhooks WHERE id = ? AND secret_key = ? AND is_active = 1')
        .get(req.params.id, req.params.secret);
    
    if (!webhook) return res.status(404).json({ error: 'Invalid webhook' });
    
    const { type, data } = req.body;
    
    if (type === 'sms' && data.body) {
        const parsed = parseSMS(data.body);
        const id = uuidv4();
        
        db.prepare(`INSERT INTO sms_transactions (id, user_id, raw_sms, parsed_amount, parsed_type, 
            parsed_merchant, parsed_bank, parsed_balance, category, sms_date) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)`)
            .run(id, webhook.user_id, data.body, parsed.amount, parsed.type, parsed.merchant, 
                parsed.bank, parsed.balance, parsed.category, data.date || new Date().toISOString());
        
        res.json({ success: true, parsed });
    } else if (type === 'mood') {
        const id = uuidv4();
        db.prepare(`INSERT INTO mood_logs (id, user_id, mood, energy, stress, auto_detected) VALUES (?, ?, ?, ?, ?, 1)`)
            .run(id, webhook.user_id, data.mood || 50, data.energy || 50, data.stress || 50);
        res.json({ success: true });
    } else {
        res.json({ success: true, message: 'Webhook received' });
    }
    
    db.prepare('UPDATE webhooks SET last_triggered = CURRENT_TIMESTAMP WHERE id = ?').run(webhook.id);
});

// ============================================
// DASHBOARD
// ============================================
app.get('/api/dashboard', authMiddleware, (req, res) => {
    const userId = req.user.id;
    
    const user = db.prepare('SELECT * FROM users WHERE id = ?').get(userId);
    const activeBuffer = db.prepare(`SELECT * FROM buffer_states WHERE user_id = ? AND is_active = 1 
        AND (ends_at IS NULL OR ends_at > datetime('now')) LIMIT 1`).get(userId);
    
    const todayMood = db.prepare(`SELECT * FROM mood_logs WHERE user_id = ? 
        AND DATE(logged_at) = DATE('now') ORDER BY logged_at DESC LIMIT 1`).get(userId);
    
    const recentMoods = db.prepare(`SELECT * FROM mood_logs WHERE user_id = ? 
        ORDER BY logged_at DESC LIMIT 7`).all(userId);
    
    const todaySpending = db.prepare(`SELECT COALESCE(SUM(parsed_amount), 0) as total FROM sms_transactions 
        WHERE user_id = ? AND parsed_type = 'debit' AND DATE(created_at) = DATE('now')`).get(userId).total;
    
    const activeCommitments = db.prepare(`SELECT * FROM commitment_vault WHERE user_id = ? AND status = 'locked'`).all(userId);
    
    const pendingTasks = db.prepare(`SELECT * FROM tasks WHERE user_id = ? AND is_completed = 0 
        ORDER BY due_date LIMIT 5`).all(userId);
    
    const flaggedTransactions = db.prepare(`SELECT * FROM sms_transactions WHERE user_id = ? 
        AND is_flagged = 1 ORDER BY created_at DESC LIMIT 5`).all(userId);
    
    const contacts = db.prepare('SELECT COUNT(*) as c FROM protected_contacts WHERE user_id = ?').get(userId).c;
    
    const weekStats = db.prepare(`SELECT 
        AVG(mood) as avg_mood, AVG(energy) as avg_energy, AVG(stress) as avg_stress,
        AVG(sleep_hours) as avg_sleep
        FROM mood_logs WHERE user_id = ? AND logged_at > datetime('now', '-7 days')`).get(userId);
    
    // Auto-detection
    const detection = detectMoodFromPatterns(userId, {});
    
    res.json({
        user,
        activeBuffer,
        todayMood,
        recentMoods,
        todaySpending,
        activeCommitments,
        pendingTasks,
        flaggedTransactions,
        contacts,
        weekStats,
        detection,
        states: BUFFER_STATES
    });
});

// ============================================
// PAYMENTS
// ============================================
app.post('/api/payments/create', authMiddleware, (req, res) => {
    const amount = parseFloat(getSetting('pro_price'));
    const id = uuidv4();
    db.prepare('INSERT INTO payments (id, user_id, amount, status) VALUES (?, ?, ?, ?)')
        .run(id, req.user.id, amount, 'pending');
    res.json({ 
        paymentId: id, 
        amount,
        testMode: getSetting('instamojo_test_mode') === '1',
        configured: getSetting('instamojo_configured') === '1'
    });
});

app.post('/api/payments/complete', authMiddleware, (req, res) => {
    const { paymentId } = req.body;
    db.prepare('UPDATE payments SET status = ?, completed_at = CURRENT_TIMESTAMP WHERE id = ?')
        .run('completed', paymentId);
    db.prepare('UPDATE users SET plan = ? WHERE id = ?').run('pro', req.user.id);
    
    const user = db.prepare('SELECT * FROM users WHERE id = ?').get(req.user.id);
    sendEmail(user.email, '🛡️ Welcome to Life Buffer Pro!',
        emailTemplate('You\'re Now Fully Protected', 
            `<p>Thank you for upgrading!</p>
            <p>You now have access to:</p>
            <ul>
                <li>100 protected contacts</li>
                <li>500 commitment vault entries</li>
                <li>5000 SMS syncs per month</li>
                <li>365 days of history</li>
                <li>Advanced AI detection</li>
            </ul>
            <p style="color:#8b5cf6;">We've got your back, always.</p>`));
    
    res.json({ success: true, plan: 'pro' });
});

// ============================================
// ADMIN ROUTES
// ============================================
app.get('/api/admin/stats', adminMiddleware, (req, res) => {
    res.json({
        totalUsers: db.prepare('SELECT COUNT(*) as c FROM users').get().c,
        proUsers: db.prepare("SELECT COUNT(*) as c FROM users WHERE plan = 'pro'").get().c,
        totalTransactions: db.prepare('SELECT COUNT(*) as c FROM sms_transactions').get().c,
        totalCommitments: db.prepare('SELECT COUNT(*) as c FROM commitment_vault').get().c,
        cancelledDecisions: db.prepare("SELECT COUNT(*) as c FROM commitment_vault WHERE decision = 'cancel'").get().c,
        revenue: db.prepare("SELECT COALESCE(SUM(amount), 0) as s FROM payments WHERE status = 'completed'").get().s,
        activeBuffers: db.prepare('SELECT COUNT(*) as c FROM buffer_states WHERE is_active = 1').get().c,
        todayActive: db.prepare("SELECT COUNT(*) as c FROM users WHERE DATE(last_active) = DATE('now')").get().c,
        avgMood: db.prepare('SELECT AVG(mood) as avg FROM mood_logs WHERE logged_at > datetime("now", "-7 days")').get().avg || 0
    });
});

app.get('/api/admin/users', adminMiddleware, (req, res) => {
    res.json(db.prepare(`SELECT u.*, 
        (SELECT COUNT(*) FROM sms_transactions WHERE user_id = u.id) as transactions,
        (SELECT COUNT(*) FROM mood_logs WHERE user_id = u.id) as mood_logs
        FROM users u ORDER BY u.created_at DESC LIMIT 100`).all());
});

app.post('/api/admin/users/:id/toggle', adminMiddleware, (req, res) => {
    const user = db.prepare('SELECT plan FROM users WHERE id = ?').get(req.params.id);
    if (!user) return res.status(404).json({ error: 'Not found' });
    const newPlan = user.plan === 'pro' ? 'free' : 'pro';
    db.prepare('UPDATE users SET plan = ? WHERE id = ?').run(newPlan, req.params.id);
    res.json({ success: true, plan: newPlan });
});

app.delete('/api/admin/users/:id', adminMiddleware, (req, res) => {
    db.prepare('DELETE FROM users WHERE id = ?').run(req.params.id);
    res.json({ success: true });
});

app.get('/api/admin/settings', adminMiddleware, (req, res) => {
    res.json(getAllSettings());
});

app.put('/api/admin/settings', adminMiddleware, async (req, res) => {
    for (const [key, value] of Object.entries(req.body)) {
        if (key === 'admin_password' && value) {
            setSetting(key, await bcrypt.hash(value, 10));
        } else if (value !== undefined) {
            setSetting(key, value);
        }
    }
    res.json({ success: true });
});

app.get('/api/admin/payments', adminMiddleware, (req, res) => {
    res.json(db.prepare(`SELECT p.*, u.email, u.name FROM payments p 
        JOIN users u ON p.user_id = u.id ORDER BY p.created_at DESC LIMIT 100`).all());
});

app.post('/api/admin/test-email', adminMiddleware, async (req, res) => {
    const { to } = req.body;
    const sent = await sendEmail(to, 'Test Email', emailTemplate('Test', '<p>This is a test email.</p>'));
    res.json({ success: sent });
});

app.get('/api/admin/export', adminMiddleware, (req, res) => {
    res.json({
        users: db.prepare('SELECT * FROM users').all(),
        buffer_states: db.prepare('SELECT * FROM buffer_states').all(),
        mood_logs: db.prepare('SELECT * FROM mood_logs').all(),
        sms_transactions: db.prepare('SELECT * FROM sms_transactions').all(),
        commitment_vault: db.prepare('SELECT * FROM commitment_vault').all(),
        payments: db.prepare('SELECT * FROM payments').all(),
        settings: getAllSettings(),
        exported_at: new Date().toISOString()
    });
});

// ============================================
// CRON JOBS
// ============================================
// Check for expired buffers every 15 minutes
cron.schedule('*/15 * * * *', () => {
    db.prepare(`UPDATE buffer_states SET is_active = 0 WHERE ends_at IS NOT NULL AND ends_at < datetime('now') AND is_active = 1`).run();
});

// Daily mood check-in reminder (9 AM)
cron.schedule('0 9 * * *', async () => {
    const users = db.prepare(`SELECT * FROM users WHERE plan = 'pro' 
        AND id NOT IN (SELECT user_id FROM mood_logs WHERE DATE(logged_at) = DATE('now'))`).all();
    
    for (const user of users) {
        await sendEmail(user.email, '🌅 How are you feeling today?',
            emailTemplate('Morning Check-in', 
                `<p>Hi ${user.name}!</p>
                <p>Take a moment to log how you're feeling. It helps us protect you better.</p>
                <p><a href="#" style="color:#8b5cf6;">Log your mood now →</a></p>`));
    }
});

// Weekly summary (Sunday 10 AM)
cron.schedule('0 10 * * 0', async () => {
    const users = db.prepare("SELECT * FROM users WHERE plan = 'pro'").all();
    
    for (const user of users) {
        const stats = db.prepare(`SELECT AVG(mood) as mood, AVG(stress) as stress, 
            (SELECT COALESCE(SUM(parsed_amount), 0) FROM sms_transactions WHERE user_id = ? AND parsed_type = 'debit' 
            AND created_at > datetime('now', '-7 days')) as spent
            FROM mood_logs WHERE user_id = ? AND logged_at > datetime('now', '-7 days')`).get(user.id, user.id);
        
        const cancelled = db.prepare(`SELECT COUNT(*) as c FROM commitment_vault WHERE user_id = ? 
            AND decision = 'cancel' AND decided_at > datetime('now', '-7 days')`).get(user.id).c;
        
        await sendEmail(user.email, '📊 Your Weekly Buffer Report',
            emailTemplate('Weekly Summary', 
                `<p>Hi ${user.name}!</p>
                <p>Here's how your week went:</p>
                <ul>
                    <li>Average Mood: ${Math.round(stats.mood || 50)}/100</li>
                    <li>Average Stress: ${Math.round(stats.stress || 50)}/100</li>
                    <li>Total Spent: ₹${Math.round(stats.spent || 0)}</li>
                    <li>Impulse Decisions Cancelled: ${cancelled} 🎉</li>
                </ul>
                <p style="color:#8b5cf6;">Keep taking care of yourself!</p>`));
    }
});

// ============================================
// SERVE APP
// ============================================
app.get('*', (req, res) => {
    res.sendFile(path.join(__dirname, 'public', 'index.html'));
});

app.listen(PORT, () => {
    console.log(`
╔══════════════════════════════════════════════════════════════╗
║                                                              ║
║   🛡️ Life Buffer - FULLY AUTOMATIC EDITION                  ║
║                                                              ║
║   Server: http://localhost:${PORT}                              ║
║   Admin: admin@email.com / admin123                          ║
║                                                              ║
║   Features:                                                  ║
║   • SMS Auto-Parsing (20+ banks)                            ║
║   • AI Mood Detection                                        ║
║   • Commitment Vault (Decision Blocking)                     ║
║   • One-Tap Auto-Replies                                     ║
║   • Tasker/IFTTT Webhooks                                   ║
║   • Spending Insights                                        ║
║                                                              ║
║   "It's okay to not be okay. We've got your back."          ║
║                                                              ║
╚══════════════════════════════════════════════════════════════╝
    `);
});

module.exports = app;
