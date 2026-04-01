const express = require('express');
const router = express.Router();
const controller = require('../../controllers/admin/suspected-attacks.controller');

router.get('/', controller.index);

module.exports = router;
