const { execFileSync } = require('node:child_process');

const uid = Number(execFileSync('id', ['-u', 'mobile-store'], { encoding: 'utf8' }).trim());
const gid = Number(execFileSync('id', ['-g', 'mobile-store'], { encoding: 'utf8' }).trim());

module.exports = {
  apps: [{
    name: 'lucia',
    script: './index.js',
    cwd: '/opt/lucia',
    interpreter: '/usr/bin/node',
    instances: 1,
    exec_mode: 'fork',
    autorestart: true,
    max_memory_restart: '600M',
    time: true,
    uid,
    gid,
    env: {
      NODE_ENV: 'production',
      HOST: '127.0.0.1',
      PORT: '3778',
      HOME: '/opt/lucia'
    }
  }]
};
