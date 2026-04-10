@echo off
echo Starting Booking Service...
cd booking-service
start "BOOKING SERVICE" cmd /k "npx nodemon index.js"
cd ..

echo Starting Payment Service...
cd payment-service
start "PAYMENT SERVICE" cmd /k "npx nodemon index.js"
cd ..

echo Both services started! Check the new terminal windows.
