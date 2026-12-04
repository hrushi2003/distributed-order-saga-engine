export type OrderStatus = 'CREATED' | 'INVENTORY_RESERVED' | 'PAID' | 'COMPLETED' | 'CANCELLED' | 'COMPENSATING';


const ALLOWED_TRANSITIONS : Record<OrderStatus,OrderStatus[]> = {
        CREATED : ["INVENTORY_RESERVED",'CANCELLED'],
        INVENTORY_RESERVED : ['PAID','COMPENSATING'],
        PAID : ['COMPLETED'],
        COMPENSATING : ['CANCELLED'],
        COMPLETED : [],
        CANCELLED : [],
}

export function canTransition(from : OrderStatus, to : OrderStatus) : boolean{
    return ALLOWED_TRANSITIONS[from].includes(to);
}

export function transition(from : OrderStatus, to : OrderStatus) : OrderStatus{
    if(!canTransition(from,to)){
        throw new Error(`Invalid order transition from ${from} to ${to}`);
    }
    return to;
}