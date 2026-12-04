const { PassThrough } = require('stream');

/**
 * Write one chunk to a target PassThrough stream and wait for `'drain'` if its buffer is full.
 * Also listens for `'error'` and `'close'` so consumer failures never hang the pump.
 * @param {import('stream').PassThrough} target
 * @param {Buffer | string} chunk
 * @param {() => Error | null} getAbortError
 */
function writeWithBackpressure(target, chunk, getAbortError) {
  const abortErr = getAbortError();
  if (abortErr) {
    return Promise.reject(abortErr);
  }
  if (target.destroyed || target.writableEnded) {
    return Promise.reject(new Error('Fan-out target stream closed unexpectedly'));
  }

  const canContinue = target.write(chunk);
  if (canContinue) {
    return Promise.resolve();
  }

  return new Promise((resolve, reject) => {
    function cleanup() {
      target.off('drain', onDrain);
      target.off('error', onError);
      target.off('close', onClose);
    }

    function onDrain() {
      cleanup();
      resolve();
    }

    function onError(err) {
      cleanup();
      reject(err);
    }

    function onClose() {
      cleanup();
      if (target.writableFinished) {
        resolve();
      } else {
        reject(getAbortError() || new Error('Fan-out target stream closed before draining'));
      }
    }

    target.once('drain', onDrain);
    target.once('error', onError);
    target.once('close', onClose);
  });
}

/**
 * Fan out a single Readable stream to multiple async consumers with coordinated lockstep
 * backpressure and bidirectional failure cancellation.
 *
 * Unlike naive `source.pipe(a); source.pipe(b);`, this pump reads each chunk via `for await`
 * and waits for ALL targets to drain before pulling the next chunk, keeping memory bounded to
 * `highWaterMark` even when one consumer (e.g., GCS or PostgreSQL) is slower than the other.
 *
 * @template T
 * @param {import('stream').Readable} sourceStream
 * @param {ReadonlyArray<(stream: import('stream').Readable) => Promise<T>>} consumers
 * @param {{ highWaterMark?: number, onTruncated?: () => Error }} [options]
 * @returns {Promise<T[]>}
 */
async function fanOutReadableStream(sourceStream, consumers, options = {}) {
  if (!sourceStream || typeof sourceStream.pipe !== 'function') {
    throw new Error('sourceStream must be a Readable stream');
  }
  if (!Array.isArray(consumers) || consumers.length === 0) {
    throw new Error('At least one consumer function is required');
  }

  const highWaterMark = options.highWaterMark ?? 64 * 1024;
  const targets = consumers.map(() => new PassThrough({ highWaterMark }));

  let aborted = false;
  let firstError = null;

  function abortAll(err) {
    if (aborted) {
      return;
    }
    aborted = true;
    firstError = err || new Error('Stream fan-out aborted');

    if (!sourceStream.destroyed) {
      sourceStream.destroy(firstError);
    }
    for (const target of targets) {
      if (!target.destroyed) {
        target.destroy(firstError);
      }
    }
  }

  async function pumpSource() {
    try {
      for await (const chunk of sourceStream) {
        if (aborted) {
          break;
        }
        await Promise.all(
          targets.map((target) => writeWithBackpressure(target, chunk, () => firstError))
        );
      }

      if (!aborted && sourceStream.truncated) {
        const truncatedErr = options.onTruncated
          ? options.onTruncated()
          : new Error('Source stream was truncated');
        abortAll(truncatedErr);
        throw truncatedErr;
      }

      if (!aborted) {
        for (const target of targets) {
          if (!target.destroyed && !target.writableEnded) {
            target.end();
          }
        }
      }
    } catch (err) {
      abortAll(err);
      throw err;
    }
  }

  const consumerPromises = consumers.map((consume, index) =>
    Promise.resolve()
      .then(() => consume(targets[index]))
      .catch((err) => {
        abortAll(err);
        throw err;
      })
  );

  const pumpPromise = pumpSource();
  const settled = await Promise.allSettled([pumpPromise, ...consumerPromises]);

  if (firstError) {
    throw firstError;
  }

  const rejected = settled.find((result) => result.status === 'rejected');
  if (rejected) {
    throw rejected.reason;
  }

  return settled.slice(1).map((result) => result.value);
}

module.exports = {
  fanOutReadableStream,
};
