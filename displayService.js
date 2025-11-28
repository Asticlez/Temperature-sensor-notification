const amqp = require('amqplib/callback_api');
const EXCHANGE_NAME = 'notifications';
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
            console.log(' [*] DisplayService waiting for messages. To exit press CTRL+C');

            // Bind the queue to the exchange
            channel.bindQueue(q.queue, EXCHANGE_NAME, '');

            // Consume messages
            channel.consume(q.queue, (msg) => {
                const messageContent = JSON.parse(msg.content.toString());

                // DisplayService: print out the temperature to screen
                console.log(` -> Display: Temp for ${messageContent.sensor_id} is ${messageContent.temperature}°C at ${messageContent.timestamp}`);

            }, {
                noAck: true
            });
        });
    });
});