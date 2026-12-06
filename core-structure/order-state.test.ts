import { describe, it, expect } from "vitest";
import { canTransition, transition, OrderStatus } from "./order-state";

describe("canTransition", () => {
  it("allows CREATED → INVENTORY_RESERVED", () => {
    expect(canTransition("CREATED", "INVENTORY_RESERVED")).toBe(true);
  });

  it("rejects skipping steps (CREATED → COMPLETED)", () => {
    expect(canTransition("CREATED", "COMPLETED")).toBe(false);
  });

  it("allows the compensation path", () => {
    expect(canTransition("INVENTORY_RESERVED", "COMPENSATING")).toBe(true);
    expect(canTransition("COMPENSATING", "CANCELLED")).toBe(true);
  });

  it("final states cannot move", () => {
    const all: OrderStatus[] = ["CREATED", "INVENTORY_RESERVED", "PAID", "COMPLETED", "CANCELLED", "COMPENSATING"];
    for (const to of all) {
      expect(canTransition("COMPLETED", to)).toBe(false);
      expect(canTransition("CANCELLED", to)).toBe(false);
    }
  });
});

describe("transition", () => {
  it("returns the new state on a valid move", () => {
    expect(transition("PAID", "COMPLETED")).toBe("COMPLETED");
  });

  it("throws on an invalid move", () => {
    expect(() => transition("CANCELLED", "PAID")).toThrow(/Invalid order transition/);
  });
});