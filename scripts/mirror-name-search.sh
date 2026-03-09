#!/bin/sh
set -e

echo "Waiting for Temporal to be ready..."
until tctl --address temporal:7233 workflow list > /dev/null 2>&1; do
  echo "Temporal not ready yet, waiting..."
  sleep 2
done

echo "Temporal is ready. Registering search attributes..."

temporal operator search-attribute create \
  --name MirrorName \
  --type Keyword \
  --address temporal:7233 2>/dev/null || echo "MirrorName already exists, skipping"

temporal operator search-attribute create \
  --name FlowType \
  --type Keyword \
  --address temporal:7233 2>/dev/null || echo "FlowType already exists, skipping"

echo "Search attributes registered successfully!"

tail -f /dev/null
