class Car:
    def __init__(self, make, model, year):
        self.make = make
        self.model = model
        self.year = year

    #__str__ is meant for user-friendly input
    def __str__(self):
        return f"{self.year} {self.make} {self.model}"
    
    #__repr__ is meant for a more detailed, unambiguous output
    def __repr__(self):
        return f"Car(make='{self.make}', model='{self.model}' , year={self.year})"
    
# Create an instance of the Car class
my_car = Car('Toyota', 'Corolla', 2021)

#example usage
print(str(my_car))   #User-friendly output: 2021 Toyota Carolla
print(repr(my_car))  # Developer friendly output: Car(make='Toyota', model='Carolla', year=2021)
