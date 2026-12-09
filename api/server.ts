import { pool } from "../core-structure/db";
import { KafkaProducerService } from "../core-structure/producer";
import { KafkaFailFast } from "../core-structure/config";
import { createApp } from "./app";


const producer = new KafkaProducerService(KafkaFailFast);
const app = createApp(producer);


const PORT = Number(process.env.PORT ?? 3000);

async function main() {
  await producer.connect();
  server = app.listen(PORT, () => console.log(`[API] listening on http://localhost:${PORT}`));
}

let server: ReturnType<typeof app.listen>;
main().catch((e) => { console.error("[API] failed to start:", e); process.exit(1); });

const shutdown = async (signal: string) => {
  console.log(`[API] ${signal} received`);
  server.close();  
  await producer.disconnect();            
  await pool.end();              
  process.exit(0);
};

process.on("SIGINT", () => shutdown("SIGINT"));
process.on("SIGTERM", () => shutdown("SIGTERM"));