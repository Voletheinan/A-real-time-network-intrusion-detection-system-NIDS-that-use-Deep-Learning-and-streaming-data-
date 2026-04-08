const express = require('express');
const router = express.Router();
const controller = require('../../controllers/admin/incidents.controller');

router.get('/', controller.index);

module.exports = router;
