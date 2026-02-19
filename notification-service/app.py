#!/usr/bin/env python3
"""
Notification Service - Microservice responsable de enviar notificaciones
Escucha eventos de órdenes, pagos y envíos
"""

import json
from kafka import KafkaConsumer
from datetime import datetime
import os

# Configurar Kafka
KAFKA_BROKER = os.getenv('KAFKA_BOOTSTRAP_SERVERS', 'localhost:9092')

# Consumer para escuchar todos los eventos
consumer = KafkaConsumer(
    'orders',
    'payments',
    'order_confirmed',
    'inventory',
    bootstrap_servers=KAFKA_BROKER,
    value_deserializer=lambda m: json.loads(m.decode('utf-8')),
    group_id='notification-service-group',
    auto_offset_reset='earliest'
)


def send_email(to, subject, body):
    """Simular envío de email"""
    print(f"\n📧 Email sent to: {to}")
    print(f"   Subject: {subject}")
    print(f"   Body: {body}")


def send_sms(phone, message):
    """Simular envío de SMS"""
    print(f"\n📱 SMS sent to: {phone}")
    print(f"   Message: {message}")


def handle_order_created(order):
    """Notificar cuando se crea una orden"""
    subject = f"Order Confirmation - {order['order_id']}"
    body = f"Your order for {order['quantity']} x {order['product']} has been received."
    send_email(order['customer'], subject, body)


def handle_payment_completed(payment):
    """Notificar cuando se procesa pago"""
    if payment['status'] == 'completed':
        subject = "Payment Successful"
        body = f"Payment of ${payment['amount']} has been processed successfully."
    else:
        subject = "Payment Failed"
        body = f"Payment of ${payment['amount']} could not be processed. Please try again."
    
    send_sms(order_id=payment['order_id'], message=f"Payment status: {payment['status']}")


def handle_order_confirmed(event):
    """Notificar cuando la orden se confirma"""
    subject = "Order Confirmed"
    body = f"Your order {event['order_id']} has been confirmed and will be shipped soon."
    print(f"\n📬 Order confirmation notification sent for {event['order_id']}")


def handle_inventory_update(inventory_event):
    """Notificar sobre cambios en inventario"""
    if inventory_event['status'] == 'available':
        print(f"\n📣 Inventory update: {inventory_event['product']} stock updated")
    elif inventory_event['status'] == 'out_of_stock':
        print(f"\n⚠️  Alert: {inventory_event['product']} is out of stock for order {inventory_event['order_id']}")


def main():
    print("🚀 Notification Service started")
    print(f"📡 Connected to Kafka: {KAFKA_BROKER}")
    print("👂 Listening for events...\n")
    
    for message in consumer:
        topic = message.topic
        data = message.value
        
        print(f"\n[{datetime.utcnow().isoformat()}] Event from '{topic}':")
        
        if topic == 'orders':
            handle_order_created(data)
        elif topic == 'payments':
            handle_payment_completed(data)
        elif topic == 'order_confirmed':
            handle_order_confirmed(data)
        elif topic == 'inventory':
            handle_inventory_update(data)


if __name__ == '__main__':
    main()
