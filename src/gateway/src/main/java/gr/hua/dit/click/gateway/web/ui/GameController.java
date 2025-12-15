package gr.hua.dit.click.gateway.web.ui;

import org.springframework.stereotype.Controller;
import org.springframework.web.bind.annotation.GetMapping;

/**
 * Game UI Controller.
 */
@Controller("/")
public class GameController {

    @GetMapping("")
    public String index() {
        return "index";
    }
}
