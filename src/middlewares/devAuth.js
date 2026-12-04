const crypto = require('crypto');
const { AppError } = require('./errorHandler');

function sha256Digest(value) {
  return crypto.createHash('sha256').update(value, 'utf8').digest();
}

/**
 * Constant-time token comparison via fixed-length SHA-256 digests so mismatched
 * token lengths do not short-circuit timing checks.
 * @param {string} presentedToken
 * @param {string} expectedToken
 */
function tokensMatch(presentedToken, expectedToken) {
  const presentedDigest = sha256Digest(presentedToken);
  const expectedDigest = sha256Digest(expectedToken);
  return crypto.timingSafeEqual(presentedDigest, expectedDigest);
}

/**
 * Development-only Bearer authentication middleware.
 * Refuses to initialize in production and validates the active user against `orders_control.users`.
 * @param {{
 *   expectedToken: string,
 *   demoUserId: string,
 *   userRepository: { findActiveUserById: (id: string) => Promise<object | null> },
 *   nodeEnv: string
 * }} options
 */
function createDevAuthMiddleware({ expectedToken, demoUserId, userRepository, nodeEnv }) {
  if (nodeEnv === 'production') {
    throw new Error('Development-only auth middleware cannot be enabled in production');
  }
  if (!expectedToken || !demoUserId || !userRepository) {
    throw new Error('expectedToken, demoUserId, and userRepository are required for devAuth');
  }

  return async function devAuthMiddleware(req, _res, next) {
    const authHeader = req.get('authorization');
    if (!authHeader) {
      return next(
        new AppError('Missing Authorization header', {
          statusCode: 401,
          code: 'UNAUTHORIZED',
        })
      );
    }

    const match = authHeader.match(/^Bearer\s+(.+)$/i);
    const presentedToken = match?.[1]?.trim();

    if (!presentedToken) {
      return next(
        new AppError('Invalid Authorization header format; expected Bearer token', {
          statusCode: 401,
          code: 'UNAUTHORIZED',
        })
      );
    }

    if (!tokensMatch(presentedToken, expectedToken)) {
      return next(
        new AppError('Invalid authentication credentials', {
          statusCode: 401,
          code: 'UNAUTHORIZED',
        })
      );
    }

    const activeUser = await userRepository.findActiveUserById(demoUserId);
    if (!activeUser) {
      return next(
        new AppError('Authenticated user is missing or inactive', {
          statusCode: 401,
          code: 'UNAUTHORIZED',
        })
      );
    }

    req.user = Object.freeze({
      id: activeUser.id,
      name: activeUser.name,
      email: activeUser.email,
      role: activeUser.role,
      isActive: activeUser.isActive,
      authMode: 'dev-only',
    });

    if (req.log) {
      req.log = req.log.child({ userId: activeUser.id, userRole: activeUser.role });
    }

    return next();
  };
}

module.exports = {
  createDevAuthMiddleware,
  tokensMatch,
};
