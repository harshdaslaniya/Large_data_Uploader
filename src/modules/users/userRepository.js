function mapUserRow(row) {
  if (!row) {
    return null;
  }

  return Object.freeze({
    id: row.id,
    name: row.name,
    email: row.email,
    role: row.role,
    isActive: row.is_active,
    createdAt: row.created_at,
    updatedAt: row.updated_at,
  });
}

/**
 * Repository for application users stored in the control database (`orders_control`).
 * Application user IDs (`users.id`) are distinct from order `customer_id` values.
 * @param {import('pg').Pool} controlPool
 */
function createUserRepository(controlPool) {
  if (!controlPool) {
    throw new Error('controlPool is required');
  }

  return {
    async findActiveUserById(userId) {
      const result = await controlPool.query(
        `
          SELECT id, name, email, role, is_active, created_at, updated_at
          FROM users
          WHERE id = $1 AND is_active = TRUE
          LIMIT 1
        `,
        [userId]
      );

      return mapUserRow(result.rows[0]);
    },

    /**
     * Idempotently seed one development-only ADMIN user.
     * Uses ON CONFLICT (id) DO NOTHING so re-runs never overwrite or duplicate records.
     * @param {{ id: string, name: string, email: string }} user
     */
    async seedDevAdminUser({ id, name, email }) {
      const insertResult = await controlPool.query(
        `
          INSERT INTO users (id, name, email, role, is_active)
          VALUES ($1, $2, $3, 'ADMIN', TRUE)
          ON CONFLICT (id) DO NOTHING
          RETURNING id, name, email, role, is_active, created_at, updated_at
        `,
        [id, name, email]
      );

      if (insertResult.rows[0]) {
        return {
          created: true,
          user: mapUserRow(insertResult.rows[0]),
        };
      }

      const existingResult = await controlPool.query(
        `
          SELECT id, name, email, role, is_active, created_at, updated_at
          FROM users
          WHERE id = $1
          LIMIT 1
        `,
        [id]
      );

      return {
        created: false,
        user: mapUserRow(existingResult.rows[0]),
      };
    },
  };
}

module.exports = {
  createUserRepository,
};
