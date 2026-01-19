const express = require('express');
const cors = require('cors');
const hes1Routes = require('./routes/hes1');

const app = express();
const PORT = process.env.PORT || 5000;

app.use(cors());
app.use(express.json());
app.use(hes1Routes);

const server = app.listen(PORT, () => {
    console.log(`${PORT} 포트에서 서버 실행 중...`);
});

server.keepAliveTimeout = 610000;
server.headersTimeout = 620000;
server.requestTimeout = 630000;