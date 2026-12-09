import { describe,it,expect,vi,beforeEach } from "vitest";
import { createApp } from "./app";
import  request  from "supertest";
import { getPrice } from "./product-store";
import { claimKey, getKey, releaseKey } from "./idempotency-store";
import { getSaga } from "../services/saga-store";




vi.mock("./product-store");
vi.mock("./idempotency-store");
vi.mock("../services/saga-store");


const sendMessage = vi.fn();
const app = createApp({sendMessage});

beforeEach(() => {
    vi.resetAllMocks();
    vi.mocked(getPrice).mockResolvedValue(20);
    vi.mocked(claimKey).mockResolvedValue(true);
})


describe("API", () => {
    it("GET /health → 200", async () => {
      const res = await request(app).get("/health");
      expect(res.status).toBe(200);
    });
  
    it("GET unknown order → 404", async () => {
      vi.mocked(getSaga).mockResolvedValue(null);
      const res = await request(app).get("/orders/nope");
      expect(res.status).toBe(404);
    });
  
    it("bad body → 400, nothing published", async () => {
      const res = await request(app).post("/orders").send({ productId: "p-1", quantity: 0 });
      expect(res.status).toBe(400);
      expect(sendMessage).not.toHaveBeenCalled();
    });
  
    it("unknown product → 400", async () => {
      vi.mocked(getPrice).mockResolvedValue(null);
      const res = await request(app).post("/orders").send({ productId: "p-99", quantity: 1 });
      expect(res.status).toBe(400);
    });
  
    it("valid order → 202 + Location, published once", async () => {
      const res = await request(app).post("/orders").send({ productId: "p-1", quantity: 1 });
      expect(res.status).toBe(202);
      expect(res.headers.location).toBe(`/orders/${res.body.orderId}`);
      expect(sendMessage).toHaveBeenCalledTimes(1);
    });
  
    it("uses the DB price, not the client's", async () => {
      await request(app).post("/orders").send({ productId: "p-1", quantity: 1, price: 1 });
      const event = sendMessage.mock.calls[0][2];   // 3rd argument = the payload
      expect(event.price).toBe(20);
    });
  
    it("same key again → replay, nothing published", async () => {
      vi.mocked(claimKey).mockResolvedValue(false);
      vi.mocked(getKey).mockResolvedValue({ orderId: "o-1", productId: "p-1", quantity: 1 });
      const res = await request(app).post("/orders")
        .set("Idempotency-Key", "k1").send({ productId: "p-1", quantity: 1 });
      expect(res.status).toBe(202);
      expect(res.body.replayed).toBe(true);
      expect(sendMessage).not.toHaveBeenCalled();
    });
  
    it("same key, different body → 422", async () => {
      vi.mocked(claimKey).mockResolvedValue(false);
      vi.mocked(getKey).mockResolvedValue({ orderId: "o-1", productId: "p-1", quantity: 2 });
      const res = await request(app).post("/orders")
        .set("Idempotency-Key", "k1").send({ productId: "p-1", quantity: 1 });
      expect(res.status).toBe(422);
    });
  
    it("Kafka fails → 500 and the key is released", async () => {
      sendMessage.mockRejectedValue(new Error("kafka down"));
      const res = await request(app).post("/orders")
        .set("Idempotency-Key", "k1").send({ productId: "p-1", quantity: 1 });
      expect(res.status).toBe(500);
      expect(releaseKey).toHaveBeenCalledWith("k1");
    });
  });