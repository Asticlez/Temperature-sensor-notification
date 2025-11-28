const amqp = require('amqplib/callback_api');
const fs = require('fs');
const EXCHANGE_NAME = 'notifications';
const LOG_FILE = 'temperature_log.txt';
const HOST = 'amqp://localhost';

amqp.connect(HOST, (error0, connection) => {
    if (error0) {
        throw error0;
    }
    connection.createChannel((error1, channel) => {
        if (error1) {
            throw error1;
        }

        channel.assertExchange(EXCHANGE_NAME, 'fanout', { durable: false });

        // Create a temporary, exclusive queue
        channel.assertQueue('', { exclusive: true }, (error2, q) => {
            if (error2) {
                throw error2;
            }
            console.log(' [*] LogService waiting for messages. To exit press CTRL+C');

            // Bind the queue to the exchange
            channel.bindQueue(q.queue, EXCHANGE_NAME, '');

            // Consume messages
            channel.consume(q.queue, (msg) => {
                const messageContent = JSON.parse(msg.content.toString());
                const logLine = `${messageContent.timestamp} | ${messageContent.sensor_id} | Temp: ${messageContent.temperature}°C\n`;

                // LogService: save the temperature to a text file
                fs.appendFile(LOG_FILE, logLine, (err) => {
                    if (err) {
                        console.error('Failed to write to log file:', err);
                    } else {
                        console.log(` -> Log: Saved entry to ${LOG_FILE}`);
                    }
                });

            }, {
                noAck: true
            });
        });
    });
});