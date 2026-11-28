#!/bin/sh
# =====================================================================
#  Attack scenarios against the ubuntu-srv server
#
#    web        : 5 valid pages then 25 missing pages (404)
#                 → rule http_error_spike
#    bruteforce : 6 wrong SSH passwords on a non-existent account
#                 → rule bruteforce_ssh
#    success    : 3 wrong passwords then the right one on a real account
#                 → rule success_after_failures
#    all        : the three scenarios in a row
# =====================================================================
set -u

TARGET="${TARGET:-ubuntu-srv}"
SRV_USER="${SRV_USER:-webadmin}"
SRV_PASSWORD="${SRV_PASSWORD:-webadmin}"
SSH_OPTS="-o StrictHostKeyChecking=no -o UserKnownHostsFile=/dev/null -o NumberOfPasswordPrompts=1 -o ConnectTimeout=5 -o LogLevel=ERROR"

info() { echo "[attacker] $*"; }

# ssh_attempt <account> <password>: one SSH login attempt
ssh_attempt() {
  # shellcheck disable=SC2086
  sshpass -p "$2" ssh ${SSH_OPTS} "$1@${TARGET}" true 2>/dev/null
}

scenario_web() {
  info "HTTP: 5 valid pages then 25 missing pages on http://${TARGET}/"
  for i in 1 2 3 4 5; do curl -s -o /dev/null "http://${TARGET}/"; done
  i=0; codes=""
  while [ $i -lt 25 ]; do
    i=$((i+1))
    codes="${codes}$(curl -s -o /dev/null -w '%{http_code}' "http://${TARGET}/admin-${i}.php") "
  done
  info "HTTP status codes received: ${codes}"
}

scenario_bruteforce() {
  info "SSH: 6 wrong passwords for the non-existent account \"admin\""
  for password in 123456 password admin root qwerty letmein; do
    ssh_attempt admin "${password}" && info "unexpected login!"
  done
  info "6 attempts rejected"
}

scenario_success() {
  info "SSH: 3 wrong passwords then the right one for account \"${SRV_USER}\""
  for password in 000000 111111 222222; do ssh_attempt "${SRV_USER}" "${password}"; done
  if ssh_attempt "${SRV_USER}" "${SRV_PASSWORD}"; then
    info "successful login after 3 failures"
  else
    info "ERROR: login with the right password failed (check SRV_PASSWORD)"
    exit 1
  fi
}

info "attacker: $(hostname -i 2>/dev/null) → target: ${TARGET}"
case "${1:-all}" in
  web)        scenario_web ;;
  bruteforce) scenario_bruteforce ;;
  success)    scenario_success ;;
  all)        scenario_web; scenario_bruteforce; scenario_success ;;
  *)          echo "Usage: attacks.sh [all|web|bruteforce|success]"; exit 2 ;;
esac
info "done: alerts appear in the Spark terminal within 10 to 20 s"
