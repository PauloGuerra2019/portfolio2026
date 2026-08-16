use axum::{extract::State, response::{Html, IntoResponse, Redirect}, routing::{get, post}, Form, Router};
use askama::Template;
use serde::Deserialize;
use sqlx::{PgPool, Row};
use std::{env, net::SocketAddr};
use tower_http::{services::ServeDir, trace::TraceLayer};
use uuid::Uuid;

#[derive(Clone)]
struct AppState { db: PgPool }

#[derive(Template)]
#[template(source = "<!doctype html><html lang=\"pt-BR\"><head><meta charset=\"utf-8\"><meta name=\"viewport\" content=\"width=device-width,initial-scale=1\"><title>Carteira Rust</title><link rel=\"stylesheet\" href=\"/static/app.css\"></head><body><main><h1>Carteira de Investimentos</h1><p>Fullstack Rust + Axum + PostgreSQL + Askama</p><div class=\"cards\"><section><small>Patrimônio</small><strong>R$ {{ total }}</strong></section><section><small>Ativos</small><strong>{{ assets }}</strong></section></div><h2>Movimentações</h2><table><tr><th>Ativo</th><th>Tipo</th><th>Qtd.</th><th>Preço</th></tr>{% for x in transactions %}<tr><td>{{ x.symbol }}</td><td>{{ x.kind }}</td><td>{{ x.quantity }}</td><td>R$ {{ x.price }}</td></tr>{% endfor %}</table><form method=\"post\" action=\"/transactions\"><input name=\"symbol\" placeholder=\"PETR4\" required><select name=\"kind\"><option>BUY</option><option>SELL</option></select><input name=\"quantity\" type=\"number\" step=\"0.0001\" placeholder=\"Quantidade\" required><input name=\"price\" type=\"number\" step=\"0.01\" placeholder=\"Preço\" required><button>Registrar</button></form></main></body></html>", ext = "html"]
struct Dashboard { total: String, assets: i64, transactions: Vec<TxView> }

struct TxView { symbol: String, kind: String, quantity: String, price: String }

#[derive(Deserialize)] struct TransactionForm { symbol: String, kind: String, quantity: rust_decimal::Decimal, price: rust_decimal::Decimal }

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    dotenvy::dotenv().ok();
    tracing_subscriber::fmt().with_env_filter(env::var("RUST_LOG").unwrap_or_else(|_| "info".into())).init();
    let db = PgPool::connect(&env::var("DATABASE_URL")?).await?;
    sqlx::migrate!().run(&db).await?;
    let state = AppState { db };
    let app = Router::new().route("/", get(dashboard)).route("/health", get(|| async { "ok" })).route("/transactions", post(create_transaction)).nest_service("/static", ServeDir::new("static")).layer(TraceLayer::new_for_http()).with_state(state);
    let addr: SocketAddr = "0.0.0.0:3000".parse()?;
    let listener = tokio::net::TcpListener::bind(addr).await?;
    axum::serve(listener, app).await?;
    Ok(())
}

async fn dashboard(State(state): State<AppState>) -> impl IntoResponse {
    let total: rust_decimal::Decimal = sqlx::query_scalar("SELECT COALESCE(SUM(quantity * price), 0) FROM transactions WHERE kind = 'BUY'").fetch_one(&state.db).await.unwrap_or_default();
    let assets: i64 = sqlx::query_scalar("SELECT COUNT(DISTINCT symbol) FROM transactions").fetch_one(&state.db).await.unwrap_or(0);
    let rows = sqlx::query("SELECT symbol, kind, quantity, price FROM transactions ORDER BY created_at DESC LIMIT 50").fetch_all(&state.db).await.unwrap_or_default();
    let transactions = rows.into_iter().map(|r| TxView { symbol: r.get("symbol"), kind: r.get("kind"), quantity: r.get::<rust_decimal::Decimal,_>("quantity").to_string(), price: r.get::<rust_decimal::Decimal,_>("price").to_string() }).collect();
    Html(Dashboard { total: total.to_string(), assets, transactions }.render().unwrap())
}

async fn create_transaction(State(state): State<AppState>, Form(form): Form<TransactionForm>) -> Redirect {
    let _ = sqlx::query("INSERT INTO transactions (id, symbol, kind, quantity, price) VALUES ($1,$2,$3,$4,$5)").bind(Uuid::new_v4()).bind(form.symbol.to_uppercase()).bind(form.kind).bind(form.quantity).bind(form.price).execute(&state.db).await;
    Redirect::to("/")
}
