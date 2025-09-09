from fastapi import FastAPI

app = FastAPI()

@app.get("/")
def root():
    return {"status": "Alert Broker base is running!"}
