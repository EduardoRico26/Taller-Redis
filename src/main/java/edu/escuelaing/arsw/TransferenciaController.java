package edu.escuelaing.arsw;


import edu.escuelaing.arsw.producer.TransferenciaProducer;

import org.springframework.web.bind.annotation.*;


@RestController
@RequestMapping("/transferencias")
public class TransferenciaController {


    private final TransferenciaProducer producer;


    public TransferenciaController(
            TransferenciaProducer producer
    ){

        this.producer = producer;

    }



    @PostMapping
    public String crear(){


        return producer
                .crearTransferencia()
                .getValue();

    }

}