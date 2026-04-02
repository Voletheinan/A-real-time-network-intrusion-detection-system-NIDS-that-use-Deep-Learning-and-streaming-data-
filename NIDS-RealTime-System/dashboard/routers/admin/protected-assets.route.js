const express = require('express');
const router = express.Router();
const controller = require('../../controllers/admin/protected-assets.controller');

router.get('/', controller.index);

module.exports = router;
