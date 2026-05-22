#!/bin/bash

# MapReduce test script.
# Run from: cd src/mr && bash test-mr.sh

set -e

MRDIR="$(cd "$(dirname "$0")/../.." && pwd)"
MAINDIR="$MRDIR/main"
MRAPPSDIR="$MRDIR/mrapps"

# Download sample input files (gutenberg books) if not present.
INPUTS=""
for file in pg-being_ernest pg-dorian_gray pg-frankenstein pg-grimm pg-huckleberry_finn pg-metamorphosis pg-sherlock_holmes pg-tom_sawyer; do
  if [ ! -f "$MAINDIR/$file.txt" ]; then
    echo "Note: $file.txt not found in main/. Generating dummy input."
    echo "Hello world test input" > "$MAINDIR/$file.txt"
  fi
  INPUTS="$INPUTS $file.txt"
done

cd "$MAINDIR"

# Clean up previous runs.
rm -f mr-tmp-* mr-out-* mr-wc-all*

# Build word count plugin.
echo ">>> Building wc plugin..."
go build -buildmode=plugin -o wc.so "$MRAPPSDIR/wc.go"

# Run sequential for reference output.
echo ">>> Running sequential MapReduce..."
go run mrsequential.go wc.so $INPUTS
sort mr-out-0 > mr-wc-all-seq.txt

# Run distributed MapReduce.
echo ">>> Running distributed MapReduce..."
go run mrcoordinator.go $INPUTS &
COORDINATOR_PID=$!

for i in 1 2 3; do
  go run mrworker.go wc.so &
done

# Wait for coordinator to finish.
wait $COORDINATOR_PID 2>/dev/null || true
sleep 1

# Combine and sort reduce outputs.
cat mr-out-* 2>/dev/null | sort > mr-wc-all-dist.txt

# Compare.
if diff mr-wc-all-seq.txt mr-wc-all-dist.txt > /dev/null 2>&1; then
  echo "--- PASS: distributed output matches sequential output"
else
  echo "--- FAIL: outputs differ"
  diff mr-wc-all-seq.txt mr-wc-all-dist.txt | head -20
  exit 1
fi

# Clean up.
rm -f mr-tmp-* mr-out-* wc.so

echo "=== All MapReduce tests passed! ==="
