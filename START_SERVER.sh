#!/usr/bin/env sh
set -eu
cd "$(dirname "$0")"
if ! command -v node >/dev/null 2>&1; then
  echo "Node.js 20 или новее не найден. Установи Node.js с https://nodejs.org/"
  exit 1
fi
node -e 'if (Number(process.versions.node.split(".")[0]) < 20) process.exit(1)' || {
  echo "Нужен Node.js 20 или новее. Текущая версия: $(node -v)"
  exit 1
}
echo "Steal a Zoxly: http://localhost:3000"
echo "Сервер остановится после Ctrl+C."
exec node server.js
