import { EachMessagePayload } from "kafkajs";
import { OrderStatus } from "./order-state";
import { type } from "os";



export const topics : string[] = ['order-events','inventory-commands','payment-commands'];
export interface MessageEnvelope<T> {
  eventId: string;
  eventType: string;
  version: string;
  payload: T;
  metadata?: {
    correlationId?: string;
    source?: string;
    timestamp?: string;
  };
}
export type MessageHandler<T> = (envelope: MessageEnvelope<T>, raw: EachMessagePayload) => Promise<void>;

export type OrderCreated = {
  orderId : string,
  productId : string,
  quantity : number,
  status : OrderStatus,
  price : number
}

export type ReserveInventory = {
  orderId : string,
  productId : string,
  quantity : number
}

export type ReleaseInventory = {
  orderId : string,
  quantity : number,
  productId : string
}

export type ProcessPayment = {
  orderId : string,
  amount : number,
  currency : string
}


export type InventoryReserved = { orderId: string };
export type InventoryFailed   = { orderId: string; reason: string };
export type InventoryReleased = { orderId: string };

export type PaymentCompleted  = { orderId: string; transactionId : string }; 
export type PaymentFailed     = { orderId: string; reason: string };