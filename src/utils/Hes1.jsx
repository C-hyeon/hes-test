import { useState, useEffect, useRef } from 'react';

const Hes1 = () => {
    const [logs, setLogs] = useState([]);
    const [status, setStatus] = useState('Initializing...');
    const isMounted = useRef(true);

    useEffect(() => {
        isMounted.current = true;
        startLongPolling();
        return () => { isMounted.current = false; };
    }, []);

    const startLongPolling = async () => {
        if (!isMounted.current) return;
        setStatus('서버 응답 대기 중...');
        
        try {
            const response = await fetch('http://localhost:5000/api/events/subscribe');
            if (response.status === 502) {
                await reconnect();
                return;
            }

            if (response.status !== 200) { throw new Error(response.statusText); }

            const result = await response.json();

            handleResponse(result);
        } catch (error) {
            console.error("Long Polling 에러 : ", error);
            setStatus('에러 발생... 재연결 시도 중...');
            setTimeout(() => startLongPolling(), 3000); 
        }
    };

    const handleResponse = (result) => {
        const timestamp = new Date().toLocaleTimeString();

        if (result.status === 'success') {
            setLogs(prev => [`[${timestamp}] 이벤트 획득!!`, ...prev]);
            console.log('Event Data:', result.event);
        } else if (result.status === 'timeout') {
            setLogs(prev => [`[${timestamp}] 타임아웃!! 재연결 중...`, ...prev]);
            console.log('Timeout Data:', result.data);
        }

        startLongPolling();
    };

    const reconnect = () => {
        return new Promise(resolve => {
            setTimeout(() => {
                startLongPolling();
                resolve();
            }, 1000);
        });
    }

    return (
        <div style={{ padding: '20px' }}>
            <h2>Hybrid Event Synchronization</h2>
            <div style={{ marginBottom: '10px', padding: '10px', background: '#999999ff' }}>
                <strong>Current Status:</strong> {status}
            </div>
            
            <h3>Event Logs:</h3>
            <div style={{ height: '300px', overflowY: 'scroll', border: '1px solid #ccc', padding: '10px' }}>
                {logs.map((log, index) => ( <div key={index}>{log}</div> ))}
            </div>
        </div>
    );
}

export default Hes1;