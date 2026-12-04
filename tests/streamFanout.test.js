const { describe, it } = require('node:test');
const assert = require('node:assert/strict');
const { Readable } = require('stream');
const { fanOutReadableStream } = require('../src/utils/streamFanout');

describe('Coordinated Stream Fan-Out (Backpressure & Failure Propagation)', () => {
  it('enforces lockstep backpressure when one consumer is slower than the other', async () => {
    let chunksEmitted = 0;
    let bytesEmitted = 0;
    let slowBytes = 0;
    let fastBytes = 0;
    const totalChunks = 25;
    const chunkSize = 16 * 1024;
    const totalBytes = totalChunks * chunkSize;
    const chunkPayload = Buffer.alloc(chunkSize, 'a');

    const source = new Readable({
      highWaterMark: chunkSize,
      read() {
        if (chunksEmitted >= totalChunks) {
          this.push(null);
          return;
        }
        chunksEmitted += 1;
        bytesEmitted += chunkSize;
        this.push(chunkPayload);
      },
    });

    let maxLeadBytes = 0;

    const [fastTotal, slowTotal] = await fanOutReadableStream(
      source,
      [
        async (streamA) => {
          for await (const chunk of streamA) {
            fastBytes += chunk.length;
            const lead = bytesEmitted - slowBytes;
            if (lead > maxLeadBytes) {
              maxLeadBytes = lead;
            }
          }
          return fastBytes;
        },
        async (streamB) => {
          for await (const chunk of streamB) {
            await new Promise((resolve) => setTimeout(resolve, 4));
            slowBytes += chunk.length;
          }
          return slowBytes;
        },
      ],
      { highWaterMark: chunkSize }
    );

    assert.equal(fastTotal, totalBytes);
    assert.equal(slowTotal, totalBytes);
    assert.ok(
      maxLeadBytes <= 6 * chunkSize,
      `Expected bounded lead bytes (<= ${6 * chunkSize}), got ${maxLeadBytes}`
    );
  });

  it('aborts the source stream and sibling consumer when one consumer fails', async () => {
    let siblingAborted = false;
    let chunksGenerated = 0;

    const source = new Readable({
      read() {
        chunksGenerated += 1;
        if (chunksGenerated > 1000) {
          this.push(null);
          return;
        }
        this.push(Buffer.alloc(32 * 1024, 'x'));
      },
    });

    await assert.rejects(
      () =>
        fanOutReadableStream(
          source,
          [
            async (streamA) => {
              for await (const _chunk of streamA) {
                throw new Error('GCS stream exploded');
              }
            },
            async (streamB) => {
              try {
                for await (const _chunk of streamB) {
                  await new Promise((resolve) => setTimeout(resolve, 25));
                }
              } catch (err) {
                siblingAborted = true;
                throw err;
              }
            },
          ],
          { highWaterMark: 16 * 1024 }
        ),
      /GCS stream exploded/
    );

    assert.equal(source.destroyed, true);
    assert.equal(siblingAborted, true);
  });
});
