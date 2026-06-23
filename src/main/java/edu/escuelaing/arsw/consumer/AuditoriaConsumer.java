package edu.escuelaing.arsw.consumer;


import java.io.FileWriter;
import java.io.IOException;


import org.springframework.stereotype.Service;
import jakarta.annotation.PostConstruct;

import org.springframework.data.redis.core.RedisTemplate;
import org.springframework.data.redis.connection.stream.*;
import java.time.Duration;



@Service
public class AuditoriaConsumer {


private final RedisTemplate<String,Object> redis;



public AuditoriaConsumer(
RedisTemplate<String,Object> redis){

this.redis=redis;

}



@PostConstruct
public void iniciar(){


Thread.startVirtualThread(()->{


while(true){


var mensajes =
redis.opsForStream()
.read(
Consumer.from(
"auditoria-group",
"auditoria-1"
),

StreamReadOptions
.empty()
.count(1)
.block(Duration.ofSeconds(5)),

StreamOffset.create(
"banco.transferencias",
ReadOffset.lastConsumed()
)

);



if(!mensajes.isEmpty()){


var mensaje =
mensajes.get(0);



System.out.println(
"AUDITORIA GUARDA:"
+mensaje
);



try{

FileWriter fw =
new FileWriter(
"auditoria.log",
true
);


fw.write(
mensaje.toString()
+"\n"
);


fw.close();


}catch(IOException e){}



redis.opsForStream()
.acknowledge(
"banco.transferencias",
"auditoria-group",
mensaje.getId()
);


}


}


});


}

}