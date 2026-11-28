# =====================================================================
#  Attacker machine (simulation)
#  Runs real attacks against ubuntu-srv (SSH and HTTP) to trigger the
#  3 Spark detection rules.
#
#  Usage: docker compose run --rm attacker [scenario]
#    scenario = all (default) | web | bruteforce | success
# =====================================================================
FROM alpine:3.20

RUN apk add --no-cache openssh-client sshpass curl

COPY attacks.sh /usr/local/bin/attacks.sh
RUN chmod 755 /usr/local/bin/attacks.sh

ENTRYPOINT ["/usr/local/bin/attacks.sh"]
CMD ["all"]
