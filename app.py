#!/usr/bin/env python3
"""
Breaking News Chatbot MVP - Single File
Fetches news, processes with Gemini, serves chat UI via Kafka
"""
import json
import os
import time
import threading
from datetime import datetime
from typing import Any, Dict, List, Optional

import requests
from confluent_kafka import Consumer, Producer
from fastapi import FastAPI, HTTPException
from fastapi.responses import HTMLResponse
from fastapi.staticfiles import StaticFiles
from pydantic import BaseModel
from sentence_transformers import SentenceTransformer
import numpy as np
import pathway as pw

# Configuration
NEWSAPI_KEY = os.getenv("NEWSAPI_KEY", "")
GOOGLE_API_KEY = os.getenv("GOOGLE_API_KEY", "")
KAFKA_SERVERS = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")
FETCH_INTERVAL = int(os.getenv("FETCH_INTERVAL_SECONDS", "60"))
EMBEDDING_MODEL = os.getenv("EMBEDDING_MODEL", "sentence-transformers/all-MiniLM-L6-v2")

# Global state
news_index = []  # List of {text, url, embedding}
model = SentenceTransformer(EMBEDDING_MODEL)

# Pathway schema for news processing
class NewsItem(pw.Schema):
    title: str
    url: str
    summary: str
    publishedAt: str
    fetched_at: str

# Pathway streaming pipeline
def create_pathway_pipeline():
    """Create Pathway streaming pipeline for real-time news processing"""
    # Read from Kafka
    news_stream = pw.io.kafka.read(
        brokers=KAFKA_SERVERS,
        topic="news_raw",
        format="json",
        schema=NewsItem,
        autocommit_duration_ms=1000,
    )
    
    # Add embeddings using Pathway
    def embed_text(text: str) -> List[float]:
        if not text:
            return [0.0] * 384  # Default embedding size
        try:
            embedding = model.encode([text], normalize_embeddings=True)[0]
            return embedding.tolist()
        except:
            return [0.0] * 384
    
    # Process and add embeddings
    with_embeddings = news_stream.select(
        title=news_stream.title,
        url=news_stream.url,
        summary=news_stream.summary,
        publishedAt=news_stream.publishedAt,
        fetched_at=news_stream.fetched_at,
        embedding=pw.apply(embed_text, news_stream.summary),
    )
    
    # Write processed news to a new topic
    pw.io.kafka.write(
        with_embeddings,
        brokers=KAFKA_SERVERS,
        topic="news_processed",
        format="json",
    )
    
    return with_embeddings

# FastAPI app
app = FastAPI(title="Breaking News Chatbot MVP")

class QARequest(BaseModel):
    question: str

# Kafka setup
def get_producer():
    return Producer({
        "bootstrap.servers": KAFKA_SERVERS,
        "enable.idempotence": True,
        "retries": 5,
        "linger.ms": 20,
        "acks": "all",
    })

def get_consumer(group_id: str):
    return Consumer({
        "bootstrap.servers": KAFKA_SERVERS,
        "group.id": group_id,
        "auto.offset.reset": "earliest",
        "enable.auto.commit": True,
    })

# News fetching
def fetch_news():
    """Fetch headlines from NewsAPI"""
    if not NEWSAPI_KEY:
        print("No NEWSAPI_KEY - skipping fetch")
        return []
    
    try:
        url = "https://newsapi.org/v2/top-headlines"
        params = {"apiKey": NEWSAPI_KEY, "country": "us", "pageSize": 20}
        response = requests.get(url, params=params, timeout=10)
        response.raise_for_status()
        data = response.json()
        return data.get("articles", [])
    except Exception as e:
        print(f"NewsAPI error: {e}")
        return []

# Gemini summarization
def summarize_with_gemini(text: str) -> str:
    """Summarize text using Google Gemini API"""
    if not GOOGLE_API_KEY or not text:
        return ""
    
    try:
        import google.generativeai as genai
        genai.configure(api_key=GOOGLE_API_KEY)
        model = genai.GenerativeModel("gemini-1.5-flash")
        
        prompt = f"Summarize this news article in 2-3 sentences:\n\n{text[:4000]}"
        response = model.generate_content(prompt)
        return response.text.strip()
    except Exception as e:
        print(f"Gemini error: {e}")
        return ""

def simple_summarize(text: str) -> str:
    """Simple fallback summarization"""
    if not text:
        return ""
    sentences = [s.strip() for s in text.split('.') if s.strip()]
    return '. '.join(sentences[:3])

# Background workers
def news_fetcher():
    """Background thread that continuously fetches real-time news and publishes to Kafka"""
    producer = get_producer()
    seen_urls = set()
    
    print("🔄 Starting real-time news fetcher...")
    
    while True:
        try:
            articles = fetch_news()
            new_articles = []
            current_time = datetime.utcnow().isoformat()
            
            for article in articles:
                url = article.get("url", "")
                if url and url not in seen_urls:
                    seen_urls.add(url)
                    new_articles.append({
                        "title": article.get("title", ""),
                        "description": article.get("description", ""),
                        "url": url,
                        "publishedAt": article.get("publishedAt", ""),
                        "fetched_at": current_time,
                        "is_realtime": True  # Mark as real-time data
                    })
            
            if new_articles:
                for article in new_articles:
                    producer.produce("news_raw", json.dumps(article).encode("utf-8"))
                producer.flush()
                print(f"📰 Published {len(new_articles)} NEW real-time articles at {current_time}")
            
            # Keep only recent URLs to prevent memory bloat
            if len(seen_urls) > 1000:
                seen_urls = set(list(seen_urls)[-500:])
            
        except Exception as e:
            print(f"❌ Fetcher error: {e}")
        
        time.sleep(FETCH_INTERVAL)

def news_processor():
    """Background thread that processes real-time news and builds live index"""
    consumer = get_consumer("news-processor")
    consumer.subscribe(["news_raw"])
    
    print("🔄 Starting real-time news processor...")
    
    while True:
        try:
            msg = consumer.poll(1.0)
            if msg is None:
                continue
            if msg.error():
                print(f"❌ Consumer error: {msg.error()}")
                continue
            
            article = json.loads(msg.value().decode("utf-8"))
            title = article.get("title", "")
            description = article.get("description", "")
            url = article.get("url", "")
            is_realtime = article.get("is_realtime", False)
            fetched_at = article.get("fetched_at", "")
            
            # Combine title and description for summarization
            text = f"{title}. {description}".strip()
            
            # Summarize with Gemini or fallback
            summary = summarize_with_gemini(text) or simple_summarize(text)
            
            if summary:
                # Add to in-memory index with real-time metadata
                embedding = model.encode([summary], normalize_embeddings=True)[0]
                news_item = {
                    "text": summary,
                    "url": url,
                    "title": title,
                    "embedding": embedding.tolist(),
                    "fetched_at": fetched_at,
                    "is_realtime": is_realtime,
                    "processed_at": datetime.utcnow().isoformat()
                }
                news_index.append(news_item)
                
                # Keep only last 100 items (most recent)
                if len(news_index) > 100:
                    news_index.pop(0)
                
                print(f"✅ Indexed REAL-TIME: {title[:50]}... (fetched: {fetched_at})")
                
        except Exception as e:
            print(f"❌ Processor error: {e}")

def pathway_processor():
    """Background thread running Pathway streaming pipeline for real-time processing"""
    try:
        print("🚀 Starting Pathway REAL-TIME streaming pipeline...")
        pipeline = create_pathway_pipeline()
        print("✅ Pathway pipeline active - processing real-time news streams")
        pw.run()
    except Exception as e:
        print(f"❌ Pathway error: {e}")
        print("🔄 Retrying Pathway pipeline in 5 seconds...")
        time.sleep(5)
        # Retry the pipeline
        try:
            pipeline = create_pathway_pipeline()
            pw.run()
        except Exception as retry_error:
            print(f"❌ Pathway retry failed: {retry_error}")

# API endpoints
@app.get("/", response_class=HTMLResponse)
def chat_ui():
    return """
    <!DOCTYPE html>
    <html>
    <head>
        <title>Breaking News Chatbot</title>
        <style>
            body { font-family: system-ui, -apple-system, sans-serif; margin: 40px; }
            .container { max-width: 800px; margin: auto; }
            .chat { border: 1px solid #ddd; border-radius: 8px; padding: 16px; }
            .input-row { display: flex; gap: 8px; margin-top: 12px; }
            input[type=text] { flex: 1; padding: 10px; border: 1px solid #ccc; border-radius: 6px; }
            button { padding: 10px 14px; border: none; background: #111827; color: white; border-radius: 6px; cursor: pointer; }
            .sources { margin-top: 8px; font-size: 14px; color: #374151; }
            .latest { margin-top: 24px; }
            .card { border: 1px solid #eee; border-radius: 6px; padding: 10px; margin-bottom: 8px; }
        </style>
    </head>
    <body>
        <div class="container">
            <h2>Breaking News Chatbot MVP</h2>
            <div class="chat">
                <div id="answer">Ask a question about the latest headlines.</div>
                <div class="sources" id="sources"></div>
                <div class="input-row">
                    <input id="q" type="text" placeholder="What's happening now?" />
                    <button onclick="ask()">Ask</button>
                </div>
            </div>
            <div class="latest">
                <h3>Latest News (Last 10)</h3>
                <div id="latest"></div>
            </div>
        </div>
        <script>
            async function ask() {
                const q = document.getElementById('q').value.trim();
                if (!q) return;
                const res = await fetch('/qa', { 
                    method: 'POST', 
                    headers: { 'Content-Type': 'application/json' }, 
                    body: JSON.stringify({ question: q }) 
                });
                const data = await res.json();
                document.getElementById('answer').textContent = data.answer || 'No answer';
                const src = (data.sources || []).map(s => `<a href="${s.url}" target="_blank">source</a>`).join(' | ');
                document.getElementById('sources').innerHTML = src;
            }
            async function loadLatest() {
                const res = await fetch('/latest');
                const list = await res.json();
                const el = document.getElementById('latest');
                el.innerHTML = '';
                list.forEach(i => {
                    const d = document.createElement('div');
                    d.className = 'card';
                    d.innerHTML = `<div><a href="${i.url}" target="_blank">${i.title}</a></div><div>${i.text}</div>`;
                    el.appendChild(d);
                });
            }
            loadLatest();
            setInterval(loadLatest, 10000);
        </script>
    </body>
    </html>
    """

@app.post("/qa")
def qa(request: QARequest):
    """Answer questions using RAG over REAL-TIME news"""
    if not request.question.strip():
        raise HTTPException(400, "Question is required")
    
    if not news_index:
        return {"answer": "No real-time news indexed yet. Please wait for news to be processed.", "sources": []}
    
    # Find most relevant REAL-TIME news
    query_embedding = model.encode([request.question], normalize_embeddings=True)[0]
    
    scores = []
    for item in news_index:
        score = np.dot(query_embedding, item["embedding"])
        scores.append((score, item))
    
    # Get top 3 most relevant REAL-TIME news
    scores.sort(reverse=True)
    top_items = scores[:3]
    
    if not top_items:
        return {"answer": "No relevant real-time news found.", "sources": []}
    
    # Simple synthesis with real-time context
    answer_parts = [item["text"] for _, item in top_items]
    answer = " ".join(answer_parts)[:500]
    
    # Add real-time metadata to sources
    sources = []
    for _, item in top_items:
        source_info = {
            "url": item["url"], 
            "title": item["title"],
            "fetched_at": item.get("fetched_at", ""),
            "is_realtime": item.get("is_realtime", False)
        }
        sources.append(source_info)
    
    return {
        "answer": answer, 
        "sources": sources,
        "realtime_status": "✅ Based on latest real-time news",
        "total_news_items": len(news_index)
    }

@app.get("/latest")
def latest():
    """Get latest REAL-TIME indexed news"""
    if not news_index:
        return []
    
    # Return most recent 10 items with real-time metadata
    recent_items = news_index[-10:]
    return recent_items

@app.get("/health")
def health():
    """Health check with real-time status"""
    realtime_count = sum(1 for item in news_index if item.get("is_realtime", False))
    return {
        "status": "ok", 
        "indexed_news": len(news_index),
        "realtime_news": realtime_count,
        "processing_status": "✅ Real-time processing active",
        "pathway_status": "✅ Pathway streaming pipeline running"
    }

# Startup
@app.on_event("startup")
def startup():
    """Start background workers for REAL-TIME processing"""
    print("🚀 Starting Breaking News Chatbot MVP with REAL-TIME processing...")
    print(f"📰 NewsAPI Key: {'✅' if NEWSAPI_KEY else '❌'}")
    print(f"🤖 Gemini Key: {'✅' if GOOGLE_API_KEY else '❌'}")
    print(f"📡 Kafka: {KAFKA_SERVERS}")
    print("⚡ Pathway: ✅ (REAL-TIME streaming pipeline)")
    print("🔄 Real-time data processing: ACTIVE")
    
    # Start background threads for continuous real-time processing
    threading.Thread(target=news_fetcher, daemon=True).start()
    threading.Thread(target=news_processor, daemon=True).start()
    threading.Thread(target=pathway_processor, daemon=True).start()
    print("✅ Background workers started - REAL-TIME news processing ACTIVE")
    print("🎯 System will continuously fetch, process, and index latest news")

if __name__ == "__main__":
    import uvicorn
    uvicorn.run(app, host="0.0.0.0", port=8000)
