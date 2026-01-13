const express = require('express');
const cors = require('cors');
const { db } = require('./firebase/firebase');

const app = express();
const PORT = process.env.PORT || 5000;
app.use(cors());
app.use(express.json());

app.get('/api/events/subscribe', (req, res) => {
    const TIMEOUT_MS = 600000;
    let isResponseSent = false;
    let unsubscribe = null;
    let latestData = null;
    let isFirstRun = true;

    const timeoutId = setTimeout(() => {
        if (!isResponseSent) {
            console.log('타임아웃 : 10분 간 변경사항 없음');
            isResponseSent = true;
            if (unsubscribe) unsubscribe();

            res.json({
                status: 'timeout',
                message: 'No changes detected',
                data: latestData
            });
        }
    }, TIMEOUT_MS);

    const docRef = db.collection('TestCollection').doc('TestDocument');
    unsubscribe = docRef.onSnapshot((doc) => {
        if (doc.exists) {
            latestData = doc.data();
        } else {
            latestData = null;
        }

        if (isFirstRun) {
            isFirstRun = false;
            return;
        }
        
        if (!isResponseSent) {
            clearTimeout(timeoutId);
            isResponseSent = true;
            unsubscribe();
            
            res.json({
                status: 'success',
                event: [{ type: 'modified', data: latestData }]
            });
        }
    }, (error) => {
        console.error('Cloud Firestore 오류', error);
        if (!isResponseSent) {
            clearTimeout(timeoutId);
            isResponseSent = true;
            res.status(500).json({ error: error.message });
        }
    }); 
    
    req.on('close', () => {
        if (!isResponseSent && unsubscribe) {
            clearTimeout(timeoutId);
            unsubscribe();
        }
    });
});

const server = app.listen(PORT, () => {
    console.log(`${PORT} 포트에서 서버 실행 중...`);
});
server.keepAliveTimeout = 610000;
server.headersTimeout = 620000;
server.requestTimeout = 630000;