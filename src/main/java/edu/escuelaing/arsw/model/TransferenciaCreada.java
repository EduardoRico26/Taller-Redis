package edu.escuelaing.arsw.model;

import java.time.LocalDateTime;

public class TransferenciaCreada {

    private String eventId;
    private String transferId;
    private String from;
    private String to;
    private String amount;
    private String currency;
    private String createdAt;


    public TransferenciaCreada(){}


    public TransferenciaCreada(
            String eventId,
            String transferId,
            String from,
            String to,
            String amount,
            String currency
    ){

        this.eventId = eventId;
        this.transferId = transferId;
        this.from = from;
        this.to = to;
        this.amount = amount;
        this.currency = currency;
        this.createdAt = LocalDateTime.now().toString();

    }


    public String getEventId(){
        return eventId;
    }

    public String getTransferId(){
        return transferId;
    }

    public String getFrom(){
        return from;
    }

    public String getTo(){
        return to;
    }

    public String getAmount(){
        return amount;
    }

    public String getCurrency(){
        return currency;
    }

    public String getCreatedAt(){
        return createdAt;
    }
}