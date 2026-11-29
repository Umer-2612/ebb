// Opens CLIENTS long-lived WebSocket sessions and reconnects each one as soon
// as it closes, the way most chat and realtime clients behave. Every close is
// counted with its close code so abrupt drops (1006) can be told apart from
// clean ones (1000/1001).
//
//   k6 run -e URL=ws://localhost:30080/ws -e CLIENTS=2000 -e DURATION=5m \
//     --out json=results.json bench/k6/ws-clients.js
import { WebSocket } from 'k6/websockets';
import { Counter } from 'k6/metrics';

const URL = __ENV.URL || 'ws://localhost:30080/ws';
const CLIENTS = parseInt(__ENV.CLIENTS || '1000', 10);
const DURATION = __ENV.DURATION || '5m';
// Spread the initial connects so the warm-up itself is not a storm.
const RAMP = __ENV.RAMP || '30s';
// Clients wait a random 0..RECONNECT_JITTER_MS before reconnecting.
const RECONNECT_JITTER_MS = parseInt(__ENV.RECONNECT_JITTER_MS || '250', 10);

const connects = new Counter('ebb_connects');
const reconnects = new Counter('ebb_reconnects');
const closes = new Counter('ebb_closes');
const errors = new Counter('ebb_errors');

export const options = {
  scenarios: {
    sessions: {
      executor: 'ramping-vus',
      startVUs: 0,
      stages: [
        { duration: RAMP, target: CLIENTS },
        { duration: DURATION, target: CLIENTS },
      ],
      gracefulRampDown: '0s',
      gracefulStop: '5s',
    },
  },
  summaryTrendStats: ['avg', 'p(95)', 'max'],
};

export default function () {
  let attempt = 0;

  const connect = () => {
    const ws = new WebSocket(URL);
    const isReconnect = attempt > 0;
    attempt++;

    ws.onopen = () => {
      connects.add(1);
      if (isReconnect) reconnects.add(1);
    };
    ws.onerror = () => errors.add(1);
    ws.onclose = (e) => {
      closes.add(1, { code: String(e.code) });
      setTimeout(connect, Math.random() * RECONNECT_JITTER_MS);
    };
  };

  connect();
}
