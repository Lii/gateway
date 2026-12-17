import { loadConfig } from "./config";
import { Gateway } from "./gateway";
import { createApp } from "./server";
import { UsageStore } from "./store";

const config = loadConfig(process.env.GATEWAY_CONFIG ?? "gateway.json");
const store = new UsageStore(process.env.DATABASE_PATH ?? "gateway.db");
const app = createApp(new Gateway(config, store), store);
const port = Number(process.env.PORT ?? 8787);

app.listen(port, () => {
  console.log(`gateway listening on http://localhost:${port}`);
  console.log(`models: ${Object.keys(config.routes).join(", ")}`);
});

for (const signal of ["SIGINT", "SIGTERM"] as const) {
  process.on(signal, () => app.close(() => (store.close(), process.exit(0))));
}
