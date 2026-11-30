#!/usr/bin/env bash
# Sample a process's RSS (MiB) once a second until it exits: rss_sampler.sh <pid> <out.csv>
pid="$1"; out="$2"; echo "t_s,rss_mib" > "$out"; t=0
while kill -0 "$pid" 2>/dev/null; do
  rss=$(awk '/VmRSS/ {print int($2/1024)}' /proc/"$pid"/status 2>/dev/null || echo 0)
  echo "$t,$rss" >> "$out"; sleep 1; t=$((t+1))
done
