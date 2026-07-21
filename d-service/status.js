const express = require('express');
const { Pool } = require('pg');
const { PG_URL } = require('./config');

const pool = new Pool({ connectionString: PG_URL });
const app = express();
const PORT = process.env.STATUS_PORT || 3000;

app.get('/messages', async (req, res) => {
  const limit = parseInt(req.query.limit || '100', 10);
  const client = await pool.connect();
  try {
    const r = await client.query('SELECT * FROM messages ORDER BY created_at DESC LIMIT $1', [limit]);
    res.json(r.rows);
  } catch (err) {
    res.status(500).json({ error: String(err) });
  } finally {
    client.release();
  }
});

app.get('/deliveries', async (req, res) => {
  const limit = parseInt(req.query.limit || '100', 10);
  const client = await pool.connect();
  try {
    const r = await client.query(
      `SELECT d.*, m.name as module_name, m.url FROM deliveries d JOIN php_modules m ON m.id = d.module_id ORDER BY d.created_at DESC LIMIT $1`,
      [limit]
    );
    res.json(r.rows);
  } catch (err) {
    res.status(500).json({ error: String(err) });
  } finally {
    client.release();
  }
});

app.get('/php-modules', async (req, res) => {
  const client = await pool.connect();
  try {
    const r = await client.query('SELECT * FROM php_modules ORDER BY id');
    res.json(r.rows);
  } catch (err) {
    res.status(500).json({ error: String(err) });
  } finally {
    client.release();
  }
});

app.get('/subscriptions', async (req, res) => {
  const client = await pool.connect();
  try {
    const r = await client.query('SELECT * FROM subscriptions ORDER BY id');
    res.json(r.rows);
  } catch (err) {
    res.status(500).json({ error: String(err) });
  } finally {
    client.release();
  }
});

app.listen(PORT, () => {
  console.log(`d-service status server listening on http://localhost:${PORT}`);
});
