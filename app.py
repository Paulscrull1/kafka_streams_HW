import faust
from confluent_kafka.schema_registry import SchemaRegistryClient
from confluent_kafka.schema_registry.avro import AvroDeserializer

schema_registry_client = SchemaRegistryClient({'url': 'http://127.0.0.1:8081'})
avro_deserializer = AvroDeserializer(schema_registry_client)

app = faust.App(
    'revenue-alert-app',
    broker='kafka://127.0.0.1:9092',
)

products_topic = app.topic('products', value_serializer='raw')
purchases_topic = app.topic('purchases', value_serializer='raw')
alerts_topic = app.topic('alerts', value_serializer='json')

products_table = app.Table('products_table', default=dict, partitions=1)
revenue_table = app.Table('revenue_by_product', default=float, partitions=1).tumbling(60.0, expires=120.0)

@app.agent(products_topic)
async def process_products(products):
    async for message in products:
        product = avro_deserializer(message, None)
        product_id = str(product['id'])
        products_table[product_id] = product

@app.agent(purchases_topic)
async def process_purchases(purchases):
    async for message in purchases:
        purchase = avro_deserializer(message, None)
        product_id = str(purchase['productid'])
        
        product = products_table.get(product_id)
        if not product:
            continue
        
        price = float(product.get('price', 0.0))
        quantity = int(purchase.get('quantity', 0))
        current_revenue = price * quantity
        
        current_total = revenue_table[product_id].current()
        if current_total is None:
            current_total = 0.0
            
        new_total = current_total + current_revenue
        revenue_table[product_id] = new_total
        
        if current_total <= 3000.0 and new_total > 3000.0:
            alert = {
                "product_id": product_id,
                "product_name": product.get('name', 'Unknown'),
                "total_revenue_1min": round(new_total, 2),
                "message": f"АХУТНГ!!! АЛЕРТ: Продукт '{product.get('name')}' (ID: {product_id}) сгенерировал {new_total:.2f} за последнюю минуту!"
            }
            print(alert["message"])
            await alerts_topic.send(key=product_id, value=alert)

if __name__ == '__main__':
    app.main()