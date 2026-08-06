import time
import requests

url = "http://127.0.0.1:1234/"

# requests.Session() automatically enables HTTP Keep-Alive / connection reuse
with requests.Session() as session:
    # First POST request with body 'hello'
    response1 = session.post(url, data='hello', headers={'Content-Type': 'text/plain'})
    print(f"Req 1 Status: {response1.status_code}")

    # Wait 1 second (mimicking `sleep 1`)
    time.sleep(1)

    # Second POST request with body 'hi' over the exact same connection
    response2 = session.post(url, data='hi', headers={'Content-Type': 'text/plain'})
    print(f"Req 2 Status: {response2.status_code}")