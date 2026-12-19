const express = require('express');
const reservations = require('./reservations');
const webhooks = require('./webhooks');

const app = express();
app.use('/products', reservations);
app.use('/webhooks', webhooks);
app.listen(4000);
