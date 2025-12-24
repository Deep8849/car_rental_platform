import  express from "express";
import bodyParser from "body-parser";
import { createRental } from "./rentalController.js";

const app = express();
app.use(bodyParser.json());

app.post("/rentals", createRental);

const PORT = 30000;
app.listen(PORT, () => {
  console.log(`Rental API server is running on http://localhost:${PORT}`);
});