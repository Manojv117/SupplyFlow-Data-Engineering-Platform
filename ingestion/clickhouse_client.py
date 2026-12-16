
import clickhouse_connect

def get_clickhouse_client():

    client = clickhouse_connect.get_client(
        host="localhost",
        port=8123,
        username="default",
        password=""
    )

    return client

if __name__ == "__main__":

    client = get_clickhouse_client()

    result = client.query(
        "SELECT count() FROM bronze.orders"
    )

    print("Orders in Bronze:", result.result_rows[0][0])
