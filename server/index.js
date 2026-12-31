const express = require('express');
const cors = require('cors');
const compression = require("compression");
const hes2Routes = require('./routes/hes2');
const attachHes3 = require('./routes/hes3');

const app = express();
const PORT = process.env.PORT || 5000;

app.use(cors());
app.use(express.json());
app.use(compression());
app.use(hes2Routes);

const server = app.listen(PORT, () => {
    console.log(`${PORT} 포트에서 서버 실행 중...`);
});

attachHes3(server);

server.keepAliveTimeout = 31000;
server.headersTimeout = 32000;
server.requestTimeout = 33000;