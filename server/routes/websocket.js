const WebSocket = require('ws');

const wss = new WebSocket.Server({ port: 8080 });

console.log('8080 포트에서 WebSocket 서버 대기 중...');

wss.on('connection', (ws) => {
    console.log('새 클라이언트 연결 완료');

    ws.on('message', (message) => {
        console.log(`받은 메시지: ${message.toString()}`);
        ws.send(`보낸 메시지 확인 완료: "${message.toString()}"`);
    });

    ws.on('close', () => {
        console.log('클라이언트와 연결 끊김');
    });
});
