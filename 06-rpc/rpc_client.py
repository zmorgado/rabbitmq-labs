#!/usr/bin/env python
import pika
import uuid


class FibonacciRpcClient(object):

    def __init__(self):
        self.connection = pika.BlockingConnection(
            pika.ConnectionParameters(host='localhost'))

        self.channel = self.connection.channel()

        result = self.channel.queue_declare(queue='', exclusive=True) # Callback queue
        self.callback_queue = result.method.queue

        # Set up subscription on the callback queue in order to receive RPC responses
        self.channel.basic_consume(
            queue=self.callback_queue,
            on_message_callback=self.on_response,
            auto_ack=True)

        self.response = None
        self.corr_id = None

    def on_response(self, ch, method, props, body):
        '''Executed on every RPC response received'''
        if self.corr_id == props.correlation_id:
            self.response = body
            # Match found, store the response and break the loop in call()

    def call(self, n):
        '''
        Makes the request to the RPC server with two properties set:
        - reply_to: the callback queue to which the server should send the response
        - correlation_id: a unique identifier to correlate the response with the request (corr_id)
        '''
        self.response = None
        self.corr_id = str(uuid.uuid4())
        self.channel.basic_publish(
            exchange='',
            routing_key='rpc_queue', # RPC queue
            properties=pika.BasicProperties(
                reply_to=self.callback_queue,
                correlation_id=self.corr_id,
            ),
            body=str(n))
        while self.response is None:
            self.connection.process_data_events(time_limit=None)
        return int(self.response)


fibonacci_rpc = FibonacciRpcClient()

print(" [x] Requesting fib(10)")
response = fibonacci_rpc.call(10)
print(f" [.] Got {response}")