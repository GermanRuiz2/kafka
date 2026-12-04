// Ejemplo "Producer - Consumer desde node" del Notion (sin cambios).
// Se ejecuta desde Windows (no desde Jupyter): npm init -y ; npm install kafka-node ; node index.js
const kafka = require('kafka-node');
const client = new kafka.KafkaClient({kafkaHost: '127.0.0.1:9092'})

/* Consumer */
var consumer = new kafka.Consumer(client, [{topic:'test1'}])
consumer.on('message', function(message) {
  console.log(message)
});

/* Producer */
var producer = new kafka.Producer(client);
producer.on('ready', function () {
    setInterval(function() {
            producer.send( [ { topic: "test1", messages: "Mensaje automático cada 5 seg." } ], function (err,data) {} );
        }, 5000);
});
