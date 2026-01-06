const fs = require('fs');
const fsPromises = fs.promises;
const { Transform, pipeline } = require('stream');
const path = require('path');

const LOG_FILE = path.join(__dirname, 'system.log');
const SUMMARY_FILE = path.join(__dirname, 'summary.json');
const SUMMARY_BACKUP = path.join(__dirname, 'summary_backup.json');
//node index.js
function generateFakeLog() {
  const lines = [];
  for (let i = 0; i < 120; i++) {
    const isError = i % 5 === 0;
    const time = `2025-04-${String((i % 5) + 10).padStart(2, '0')} 10:${String(i).padStart(2, '0')}:00`;
    if (isError) {
      lines.push(`${time} | ERROR | Database timeout`);
    } else {
      lines.push(`${time} | ACCESS | User${i} | /home`);
    }
  }

  fs.writeFileSync(LOG_FILE, lines.join('\n'), 'utf8');
  console.log('Generated fake log file');
}

function readLogFile(filePath) {
  const stream = fs.createReadStream(filePath, { encoding: 'utf8' });

  let buffer = '';
  let count = 0;

  stream.on('data', chunk => {
    buffer += chunk;

    if (buffer.length > 1024 * 10) {
      stream.pause();

      process.nextTick(() => {
        buffer = '';
        stream.resume();
      });
    }

    buffer.split('\n').forEach(line => {
      if (line && count < 5) {
        console.log('LOG:', line);
        count++;
      }
    });
  });

  stream.on('end', () => console.log('Finished reading log file'));
}

function analyzeWithCallback(filePath, callback) {
  fs.readFile(filePath, 'utf8', (err, data) => {
    if (err) return callback(err);

    let access = 0;
    let error = 0;

    data.split('\n').forEach(line => {
      if (line.includes('ACCESS')) access++;
      if (line.includes('ERROR')) error++;
    });

    callback(null, { access, error });
  });
}

function analyzeWithPromise(filePath) {
  return fsPromises.readFile(filePath, 'utf8').then(data => {
    let access = 0;
    let error = 0;

    data.split('\n').forEach(line => {
      if (line.includes('ACCESS')) access++;
      if (line.includes('ERROR')) error++;
    });

    return { access, error };
  });
}

async function analyzeWithAsyncAwait(filePath) {
  const data = await fsPromises.readFile(filePath, 'utf8');

  let access = 0;
  let error = 0;

  data.split('\n').forEach(line => {
    if (line.includes('ACCESS')) access++;
    if (line.includes('ERROR')) error++;
  });

  return { access, error };
}

class LogTransformer extends Transform {
  constructor() {
    super({ readableObjectMode: true });
    this.buffer = '';
  }

  _transform(chunk, encoding, callback) {
    this.buffer += chunk.toString();
    const lines = this.buffer.split('\n');
    this.buffer = lines.pop();

    for (const line of lines) {
      if (line.includes('ERROR')) {
        const [timestamp, , message] = line.split(' | ');
        this.push(JSON.stringify({
          timestamp,
          type: 'ERROR',
          message
        }) + '\n');
      }
    }
    callback();
  }
}

function saveSummary() {
  return new Promise((resolve, reject) => {
    const readStream = fs.createReadStream(LOG_FILE);
    const writeStream = fs.createWriteStream(SUMMARY_FILE);
    const transformer = new LogTransformer();

    pipeline(readStream, transformer, writeStream, err => {
      if (err) reject(err);
      else {
        fs.writeFileSync(
          SUMMARY_BACKUP,
          fs.readFileSync(SUMMARY_FILE)
        );
        resolve();
      }
    });
  });
}

async function generateReport() {
  try {
    const stream = fs.createReadStream(SUMMARY_FILE, { encoding: 'utf8' });

    let totalErrors = 0;
    const errorsByDate = {};
    let latestError = null;

    for await (const chunk of stream) {
      chunk.split('\n').forEach(line => {
        if (!line) return;
        const obj = JSON.parse(line);
        totalErrors++;

        const date = obj.timestamp.split(' ')[0];
        errorsByDate[date] = (errorsByDate[date] || 0) + 1;

        latestError = obj.timestamp;
      });
    }

    const mostErrorDay = Object.entries(errorsByDate)
      .sort((a, b) => b[1] - a[1])[0]?.[0];

    console.log('\nBÁO CÁO HỆ THỐNG');
    console.log('- Tổng số lỗi:', totalErrors);
    console.log('- Ngày có nhiều lỗi nhất:', mostErrorDay);
    console.log('- Lỗi gần nhất:', latestError);

  } catch (err) {
    fs.readFile(SUMMARY_BACKUP, 'utf8', (e, data) => {
      if (e) console.error('Không đọc được file backup');
      else console.log('Đã đọc dữ liệu từ file backup');
    });
  }
}

async function main() {
  generateFakeLog();

  readLogFile(LOG_FILE);

  analyzeWithCallback(LOG_FILE, (err, result) => {
    if (!err) console.log('\nCallback:', result);
  });

  analyzeWithPromise(LOG_FILE)
    .then(res => console.log('Promise:', res));

  const asyncResult = await analyzeWithAsyncAwait(LOG_FILE);
  console.log('Async/Await:', asyncResult);

  await saveSummary();
  console.log('Summary saved');

  await generateReport();
}

main();
